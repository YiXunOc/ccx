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

type softTrialContextKey struct{}

func allowSoftTrial(c *gin.Context, body []byte, correlation string) bool {
	if c.Writer.Written() || c.Param("routePrefix") != "" || c.GetHeader("X-Channel") != "" || c.GetHeader("X-Routing-Scenario") != "" || c.GetHeader("Idempotency-Key") != "" || c.GetHeader("X-Idempotency-Key") != "" {
		return false
	}
	// Use only the gateway-generated correlation ID, not a user-provided header.
	h := sha256.Sum256([]byte(correlation))
	if (int(h[0])*256 + int(h[1])) >= 655 {
		return false
	}
	if d, ok := c.Request.Context().Deadline(); ok && time.Until(d) < softTrialBudget+softTrialFallbackReserve {
		return false
	}
	profile, ok := autopilot.RequestProfileFromContext(c.Request.Context())
	if !ok || !profile.Streaming || profile.Operation != "completion" || profile.HasImage || profile.HasDocument || profile.ToolUseNeed || profile.EstTokens <= 0 || profile.EstTokens > 1024 {
		return false
	}
	// Conservative v1: stateless, short, plain Responses input only. Reject tool,
	// history, explicit cache/session, background and unknown side-effect fields.
	var fields map[string]json.RawMessage
	if len(body) > 8192 || json.Unmarshal(body, &fields) != nil {
		return false
	}
	for k := range fields {
		switch k {
		case "model", "input", "instructions", "stream", "store", "max_output_tokens", "reasoning":
		default:
			return false
		}
	}
	if string(fields["store"]) != "false" {
		return false
	}
	var input string
	var limit int
	return json.Unmarshal(fields["input"], &input) == nil && input != "" && json.Unmarshal(fields["max_output_tokens"], &limit) == nil && limit > 0 && limit <= 256
}

func chooseSoftTrial(rows []scheduler.ChannelInfo) int {
	base := rows[0].LatencyRecheck
	if base == nil || !(base.ComparisonCostUSD > 0) || rows[0].Route.Kind != string(scheduler.ChannelKindResponses) {
		return -1
	}
	best := -1
	for i := 1; i < len(rows); i++ {
		v := rows[i].LatencyRecheck
		if v == nil || !v.Eligible || !(v.CostUSD > 0 && v.ExpectedCostUSD > 0 && v.ExpectedCostUSD <= base.ComparisonCostUSD) || v.Model != base.Model || v.Effort != base.Effort || rows[i].Route.Kind != string(scheduler.ChannelKindResponses) || rows[i].Route.ChannelUID == rows[0].Route.ChannelUID {
			continue
		}
		if best < 0 || v.LastObserved.Before(rows[best].LatencyRecheck.LastObserved) {
			best = i
		}
	}
	return best
}

type softTrialAttempt struct {
	budget        time.Duration
	target        *scheduler.LatencyRecheckCandidate
	reserve       func() bool
	sent          bool
	transportUsed bool
	parent        context.Context
	committed     bool
	outcome       string
	commit        func() bool
}

func (t *softTrialAttempt) matches(channelUID, baseURL, apiKey, protocol, model, effort string) bool {
	if t.target == nil || protocol != string(scheduler.ChannelKindResponses) || model != t.target.Model {
		return false
	}
	keyHash := autopilot.KeyHashFromAPIKey(apiKey)
	return keyHash == t.target.KeyHash && autopilot.GenerateEndpointUID(channelUID, baseURL, keyHash) == t.target.EndpointUID && string(autopilot.NormalizeEffortLevel(effort)) == t.target.Effort
}

func softTrialFromContext(ctx context.Context) *softTrialAttempt {
	t, _ := ctx.Value(softTrialContextKey{}).(*softTrialAttempt)
	return t
}

// The timer only owns the pre-commit phase. After commitment the stream runs
// under the original request's cancellation/deadline, not the trial timer.
func runSoftTrial(c *gin.Context, selection *scheduler.SelectionResult, trial *softTrialAttempt, attempt TrySelectedChannelFunc) MultiChannelAttemptResult {
	parent := c.Request.Context()
	trial.parent = parent
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	expires := time.Now().Add(trial.budget)
	timer := time.AfterFunc(trial.budget, cancel)
	defer timer.Stop()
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
