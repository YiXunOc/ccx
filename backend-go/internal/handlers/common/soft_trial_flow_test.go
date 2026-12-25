package common_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
)

func TestSoftTrialFailedTargetFallsBackToNormalSelection(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyRecheckDailyBudgetUSD: 0.1}, ResponsesUpstream: []config.UpstreamConfig{
		{Name: "primary", ChannelUID: "ch_primary", BaseURL: "https://primary.example.com", ServiceType: "responses", APIKeys: []string{"fixture-primary"}, Priority: 1, Status: "active"},
		{Name: "target", ChannelUID: "ch_target", BaseURL: "https://target.example.com", ServiceType: "responses", APIKeys: []string{"fixture-target"}, Priority: 2, Status: "active"},
	}}
	env := newAffinityTestEnv(t, cfg)
	defer env.cleanup()
	env.scheduler.SetCandidateFilterProvider(func(context.Context, scheduler.ChannelKind, string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
		return func(cs []scheduler.ChannelInfo, _ func(scheduler.ChannelInfo) *config.UpstreamConfig, _ func(scheduler.ChannelInfo, *config.UpstreamConfig) bool) ([]scheduler.ChannelInfo, error) {
			for i := range cs {
				cs[i].LatencyRecheck = &scheduler.LatencyRecheckCandidate{CostUSD: 0.001, ComparisonCostUSD: 0.001, ExpectedCostUSD: 0.001, Eligible: cs[i].Route.ChannelUID == "ch_target"}
			}
			return cs, nil
		}, nil
	})
	var ran bool
	for i := 0; i < 2000 && !ran; i++ {
		w := httptest.NewRecorder()
		c := newTestGinContext(w)
		body := `{"model":"fixture-model","input":"hello","stream":true,"store":false,"max_output_tokens":16}`
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
		c.Set("requestBodyBytes", []byte(body))
		c.Set("ccx.request_correlation_id", fmt.Sprintf("fixture-%d", i))
		var sequence []string
		common.HandleMultiChannelFailover(c, &config.EnvConfig{}, env.scheduler, scheduler.ChannelKindResponses, "Responses", "", "fixture-model", true, "", func(b *gin.Context, sel *scheduler.SelectionResult) common.MultiChannelAttemptResult {
			sequence = append(sequence, sel.Route.ChannelUID)
			if sel.Reason == scheduler.LatencyRecheckReason {
				ran = true
				b.Header("X-Trial-Only", "1")
				return common.MultiChannelAttemptResult{Attempted: true, FailoverError: &common.FailoverError{Status: 503}}
			}
			b.String(200, "normal response")
			return common.MultiChannelAttemptResult{Handled: true, SuccessKey: "fixture-primary"}
		}, nil, nil)
		if w.Code != 200 || w.Body.String() != "normal response" || w.Header().Get("X-Trial-Only") != "" {
			t.Fatalf("unexpected response status=%d body=%q headers=%v", w.Code, w.Body.String(), w.Header())
		}
		if ran && strings.Join(sequence, ",") != "ch_target,ch_primary" {
			t.Fatalf("sequence=%v", sequence)
		}
	}
	if !ran {
		t.Fatal("no request entered trial")
	}
}

func TestSoftTrialNotDispatchedDoesNotExcludeRoute(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyRecheckDailyBudgetUSD: 0.1}, ResponsesUpstream: []config.UpstreamConfig{
		{Name: "primary", ChannelUID: "ch_primary", BaseURL: "https://primary.example.com", ServiceType: "responses", APIKeys: []string{"fixture-primary"}, Priority: 1, Status: "active"},
		{Name: "target", ChannelUID: "ch_target", BaseURL: "https://target.example.com", ServiceType: "responses", APIKeys: []string{"fixture-target"}, Priority: 2, Status: "active"},
	}}
	env := newAffinityTestEnv(t, cfg)
	defer env.cleanup()
	env.scheduler.SetCandidateFilterProvider(func(context.Context, scheduler.ChannelKind, string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
		return func(cs []scheduler.ChannelInfo, _ func(scheduler.ChannelInfo) *config.UpstreamConfig, _ func(scheduler.ChannelInfo, *config.UpstreamConfig) bool) ([]scheduler.ChannelInfo, error) {
			for i := range cs {
				cs[i].LatencyRecheck = &scheduler.LatencyRecheckCandidate{
					CostUSD: 0.001, ComparisonCostUSD: 0.001, ExpectedCostUSD: 0.001, Eligible: cs[i].Route.ChannelUID == "ch_target",
				}
			}
			return cs, nil
		}, nil
	})

	var sequence []string
	w := httptest.NewRecorder()
	c := newTestGinContext(w)
	body := `{"model":"fixture-model","input":"hello","stream":true,"store":false,"max_output_tokens":16}`
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
	c.Set("requestBodyBytes", []byte(body))
	for i := 0; ; i++ {
		id := fmt.Sprintf("not-dispatched-fixture-%d", i)
		h := sha256.Sum256([]byte(id))
		if int(h[0])*256+int(h[1]) < 655 {
			c.Set("ccx.request_correlation_id", id)
			break
		}
	}

	common.HandleMultiChannelFailover(c, &config.EnvConfig{}, env.scheduler, scheduler.ChannelKindResponses, "Responses", "", "fixture-model", true, "", func(b *gin.Context, sel *scheduler.SelectionResult) common.MultiChannelAttemptResult {
		sequence = append(sequence, sel.Reason+":"+sel.Route.ChannelUID)
		if sel.Reason == scheduler.LatencyRecheckReason {
			return common.MultiChannelAttemptResult{Attempted: false, LastError: context.DeadlineExceeded}
		}
		if sel.Route.ChannelUID == "ch_primary" {
			return common.MultiChannelAttemptResult{Attempted: true, FailoverError: &common.FailoverError{Status: 503}}
		}
		b.String(http.StatusOK, "normal route remained available")
		return common.MultiChannelAttemptResult{Handled: true, SuccessKey: "fixture-key"}
	}, nil, nil)

	if strings.Join(sequence, ",") != scheduler.LatencyRecheckReason+":ch_target,priority_order:ch_primary,priority_order:ch_target" || w.Code != http.StatusOK || w.Body.String() != "normal route remained available" {
		t.Fatalf("response status=%d body=%q sequence=%v", w.Code, w.Body.String(), sequence)
	}
}
