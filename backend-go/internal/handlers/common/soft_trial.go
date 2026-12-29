package common

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
)

const softTrialBudget = 8 * time.Second
const softTrialFallbackReserve = 15 * time.Second

type softTrialBudgetContextKey struct{}

// WithSoftTrialBudgetForTest overrides only the pre-commit timer for this request.
func WithSoftTrialBudgetForTest(ctx context.Context, budget time.Duration) context.Context {
	return context.WithValue(ctx, softTrialBudgetContextKey{}, budget)
}

type softTrialContextKey struct{}

const skippedTrialKey = "ccx.routing.skipped_trial"

func allowSoftTrial(c *gin.Context, body []byte, correlation string, percent int) bool {
	if c.Writer.Written() || c.Param("routePrefix") != "" || c.GetHeader("X-Channel") != "" || c.GetHeader("X-Routing-Scenario") != "" || c.GetHeader("Idempotency-Key") != "" || c.GetHeader("X-Idempotency-Key") != "" {
		return false
	}
	// Use only the gateway-generated correlation ID, not a user-provided header.
	h := sha256.Sum256([]byte(correlation))
	if (int(h[0])*256 + int(h[1])) >= 65536*percent/100 {
		return false
	}
	if d, ok := c.Request.Context().Deadline(); ok && time.Until(d) < softTrialBudget+softTrialFallbackReserve {
		return false
	}
	profile, ok := autopilot.RequestProfileFromContext(c.Request.Context())
	if !ok || !profile.Streaming || profile.Operation != "completion" || profile.HasImage || profile.HasDocument || profile.ToolUseNeed || profile.EstTokens <= 0 || profile.EstTokens > 1024 {
		return false
	}
	for _, header := range []string{"Session_id", "Conversation_id", "X-Claude-Code-Session-Id", "X-Session-Id", "X-Conversation-Id", "X-Client-Request-Id"} {
		if c.GetHeader(header) != "" {
			return false
		}
	}
	return c.Request.URL.RawQuery == "" && trialBodyAllowed(body, profile.ChannelKind, false)
}

// Accept only known, bounded side-effect-free wire shapes. A converted request
// must independently pass this contract even when ingress was eligible.
func trialBodyAllowed(body []byte, kind string, wire bool) bool {
	var f map[string]json.RawMessage
	if len(body) > 8192 || json.Unmarshal(body, &f) != nil || string(f["stream"]) != "true" || string(f["store"]) != "false" {
		return false
	}
	var limit int
	var model string
	if json.Unmarshal(f["model"], &model) != nil || model == "" {
		return false
	}
	for k := range f {
		switch k {
		case "model", "stream", "store":
		case "input", "max_output_tokens", "instructions", "reasoning":
			if kind != "responses" {
				return false
			}
		case "messages", "max_tokens", "max_completion_tokens", "reasoning_effort":
			if kind != "chat" {
				return false
			}
		default:
			return false
		}
	}
	if v := f["reasoning"]; v != nil {
		var r map[string]string
		if json.Unmarshal(v, &r) != nil || len(r) != 1 || r["effort"] == "" {
			return false
		}
	}
	if v := f["reasoning_effort"]; v != nil {
		var effort string
		if json.Unmarshal(v, &effort) != nil || autopilot.NormalizeEffortLevel(effort) == "" {
			return false
		}
	}
	var input string
	switch kind {
	case "responses":
		if json.Unmarshal(f["max_output_tokens"], &limit) != nil {
			return false
		}
		if v := f["instructions"]; v != nil && json.Unmarshal(v, &input) != nil {
			return false
		}
		input = ""
		if json.Unmarshal(f["input"], &input) != nil {
			var items []map[string]json.RawMessage
			if !wire || json.Unmarshal(f["input"], &items) != nil || len(items) != 1 || len(items[0]) != 3 || string(items[0]["type"]) != `"message"` || string(items[0]["role"]) != `"user"` {
				return false
			}
			var blocks []map[string]string
			if json.Unmarshal(items[0]["content"], &blocks) != nil || len(blocks) != 1 || len(blocks[0]) != 2 || blocks[0]["type"] != "input_text" {
				return false
			}
			input = blocks[0]["text"]
		}
	case "chat":
		max := f["max_tokens"]
		if max == nil {
			max = f["max_completion_tokens"]
		} else if f["max_completion_tokens"] != nil {
			return false
		}
		var messages []map[string]string
		if json.Unmarshal(max, &limit) != nil || json.Unmarshal(f["messages"], &messages) != nil || len(messages) != 1 || len(messages[0]) != 2 || messages[0]["role"] != "user" {
			return false
		}
		input = messages[0]["content"]
	default:
		return false
	}
	return input != "" && limit > 0 && limit <= 256
}

func chooseSoftTrial(rows []scheduler.ChannelInfo) int {
	if len(rows) < 2 {
		return -1
	}
	base := rows[0].LatencyRecheck
	if base == nil || !(base.ComparisonCostUSD > 0) {
		return -1
	}
	best := -1
	for i := 1; i < len(rows); i++ {
		v := rows[i].LatencyRecheck
		if v == nil || !v.Eligible || !(v.CostUSD > 0 && v.ExpectedCostUSD > 0 && v.ExpectedCostUSD <= base.ComparisonCostUSD) || v.Model != base.Model || v.Effort != base.Effort || (v.Protocol != "" && rows[i].Route.Kind != v.Protocol) || (rows[i].Route.ChannelUID == rows[0].Route.ChannelUID && (base.KeyHash == "" || base.KeyHash == v.KeyHash)) {
			continue
		}
		if best < 0 || v.SampleWeight < rows[best].LatencyRecheck.SampleWeight || (v.SampleWeight == rows[best].LatencyRecheck.SampleWeight && v.LastObserved.Before(rows[best].LatencyRecheck.LastObserved)) {
			best = i
		}
	}
	return best
}

type softTrialAttempt struct {
	budget              time.Duration
	target              *scheduler.LatencyRecheckCandidate
	reserve             func() bool
	sent                bool
	reserved            bool
	received            bool
	firstContentPending bool
	parent              context.Context
	committed           bool
	outcome             string
	commit              func() bool
}

func (t *softTrialAttempt) matches(channelUID, baseURL, apiKey, protocol, model, effort string) bool {
	if t.target == nil || (t.target.Protocol != "" && protocol != t.target.Protocol) || model != t.target.Model {
		return false
	}
	keyHash := autopilot.KeyHashFromAPIKey(apiKey)
	return keyHash == t.target.KeyHash && autopilot.GenerateEndpointUID(channelUID, baseURL, keyHash) == t.target.EndpointUID && string(autopilot.NormalizeEffortLevel(effort)) == t.target.Effort
}

func softTrialFromContext(ctx context.Context) *softTrialAttempt {
	t, _ := ctx.Value(softTrialContextKey{}).(*softTrialAttempt)
	return t
}

// A sent trial cancelled by its own budget is an upstream timeout, not a
// client cancellation. An unsent trial remains a neutral admission miss.
func classifySoftTrialCancellation(ctx context.Context, err error) error {
	trial := softTrialFromContext(ctx)
	if trial == nil || !trial.sent || ctx.Err() == nil || trial.parent == nil {
		return err
	}
	// A cancelled body read may surface as a stream error rather than ctx.Err().
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrUpstreamStreamFailure) && !errors.Is(err, ErrStreamReadFailure) {
		return err
	}
	if trial.parent.Err() != nil {
		return context.Canceled
	}
	if trial.received && !trial.firstContentPending {
		return err
	}
	return context.DeadlineExceeded
}

// The timer only owns the pre-commit phase. After commitment the stream runs
// under the original request's cancellation/deadline, not the trial timer.
func runSoftTrial(c *gin.Context, selection *scheduler.SelectionResult, trial *softTrialAttempt, attempt TrySelectedChannelFunc) MultiChannelAttemptResult {
	if budget, ok := c.Request.Context().Value(softTrialBudgetContextKey{}).(time.Duration); ok && budget > 0 {
		trial.budget = budget
	}
	parent := c.Request.Context()
	trial.parent = parent
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	expires := time.Now().Add(trial.budget)
	timer := time.AfterFunc(trial.budget, cancel)
	defer timer.Stop()
	ensureAttemptChainState(c)
	branch := c.Copy()
	branch.Request = c.Request.Clone(context.WithValue(ctx, softTrialContextKey{}, trial))
	RestoreRequestBody(branch, GetEffectiveRequestBody(c, nil))
	writer := newRacingBranchWriter(c.Writer)
	writer.bufferLimit = 16 << 10
	branch.Writer = writer
	committed := false
	trial.commit = func() bool {
		if committed {
			return true
		}
		if writer.discarded || !time.Now().Before(expires) || ctx.Err() != nil || !timer.Stop() {
			return false
		}
		committed = true
		writer.Commit()
		return true
	}
	result := attempt(branch, selection)
	trial.committed = committed
	if committed {
		trial.outcome = "committed"
		switch {
		case errors.Is(parent.Err(), context.Canceled):
			trial.outcome = "client_cancelled"
			result.SuccessKey, result.LastError = "", context.Canceled
		case errors.Is(result.LastError, ErrStreamOutputLimit):
			trial.outcome = "output_limit"
		case result.LastError != nil:
			trial.outcome = "postcommit_failure"
		}
		// Once we bridge the writer, never replay a partial stream.
		result.Handled = true
		copyBranchKeysBack(c, branch)
		return result
	}
	if err := parent.Err(); err != nil {
		trial.outcome = "client_cancelled"
		writer.Discard()
		return MultiChannelAttemptResult{Handled: true, Attempted: trial.sent, LastError: err}
	}
	if result.Handled && writer.Status() >= http.StatusBadRequest && !writer.discarded && trial.commit() {
		// The existing handler classified this as a terminal request error.
		trial.committed = true
		trial.outcome = "terminal_request_error"
		copyBranchKeysBack(c, branch)
		return result
	}
	writer.Discard()
	switch {
	case ctx.Err() != nil:
		trial.outcome = "precommit_timeout"
	case trial.sent:
		trial.outcome = "retryable_precommit_failure"
	default:
		trial.outcome = "not_dispatched"
	}
	result.Handled = false
	result.SuccessKey = ""
	return result
}
