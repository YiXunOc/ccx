package common_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/handlers/responses"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
)

func TestLatencyRankDrivesNextResponsesHTTPRoute(t *testing.T) {
	var fastHits, slowHits atomic.Int32
	stream := func(w http.ResponseWriter, text string, delay time.Duration) {
		time.Sleep(delay)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":%q}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n", text)
	}
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		slowHits.Add(1)
		stream(w, "SLOW_OK", 45*time.Millisecond)
	}))
	defer slow.Close()
	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fastHits.Add(1)
		stream(w, "FAST_OK", 5*time.Millisecond)
	}))
	defer fast.Close()
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyScoring: config.LatencyScoringConfig{Mode: "active"}}, ResponsesUpstream: []config.UpstreamConfig{
		{Name: "slow", ChannelUID: "ch_slow", BaseURL: slow.URL, ServiceType: "responses", APIKeys: []string{"fixture-slow"}, Priority: 1, Status: "active"},
		{Name: "fast", ChannelUID: "ch_fast", BaseURL: fast.URL, ServiceType: "responses", APIKeys: []string{"fixture-fast"}, Priority: 2, Status: "active"},
	}}
	env := newAffinityTestEnv(t, cfg)
	defer env.cleanup()
	trace, err := autopilot.NewTraceStoreWithDB(nil)
	if err != nil {
		t.Fatal(err)
	}
	router := autopilot.NewSmartRouter(nil, nil, trace, env.scheduler.GetConfigManager())
	env.scheduler.SetCandidateFilterProvider(func(ctx context.Context, _ scheduler.ChannelKind, _ string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
		profile, ok := autopilot.RequestProfileFromContext(ctx)
		if !ok {
			t.Fatal("missing request profile")
		}
		return router.CandidateFilterForWithActual(&profile)
	})
	common.SetLatencyObservationHook(func(id autopilot.LatencyIdentity, cohort autopilot.LatencyCohort, observation autopilot.LatencyObservation) {
		if !router.ObserveLatency(id, cohort, observation) {
			t.Errorf("observation rejected: %+v", observation)
		}
	})
	defer common.SetLatencyObservationHook(nil)
	send := func(channel string) string {
		t.Helper()
		w := httptest.NewRecorder()
		c := newTestGinContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"sample-any-model","input":"hello","stream":true,"store":false,"max_output_tokens":16}`))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Request.Header.Set("X-API-Key", "fixture-proxy")
		if channel != "" {
			c.Request.Header.Set("X-Channel", channel)
		}
		responses.Handler(&config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}, env.scheduler.GetConfigManager(), session.NewSessionManager(time.Hour, 10, 10000), env.scheduler)(c)
		if w.Code != http.StatusOK {
			t.Fatalf("channel=%s response=%d %s", channel, w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	if !strings.Contains(send(""), "SLOW_OK") {
		t.Fatal("baseline route was not slow")
	}
	for i := 0; i < 8; i++ {
		if !strings.Contains(send("slow"), "SLOW_OK") || !strings.Contains(send("fast"), "FAST_OK") {
			t.Fatal("training send missed selected upstream")
		}
	}
	beforeFast, beforeSlow := fastHits.Load(), slowHits.Load()
	body := send("")
	if !strings.Contains(body, "FAST_OK") || fastHits.Load() != beforeFast+1 || slowHits.Load() != beforeSlow {
		t.Fatalf("measured ranking did not execute fast route: fast=%d slow=%d body=%s", fastHits.Load()-beforeFast, slowHits.Load()-beforeSlow, body)
	}
}

func TestFlushedSSETrialTimeoutChangesNextUnpinnedOutboundRoute(t *testing.T) {
	var targetHits, normalHits atomic.Int32
	var fail atomic.Bool
	var flushed atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit := targetHits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		if fail.Load() && hit <= 3 {
			http.Error(w, `{"error":{"message":"bad gateway","type":"server_error"}}`, http.StatusBadGateway)
			return
		}
		if fail.Load() {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			flushed.Store(true)
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
				t.Error("stalled stream was not cancelled")
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
		fmt.Fprint(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"TARGET_OK\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n")
	}))
	defer target.Close()
	normal := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		normalHits.Add(1)
		time.Sleep(45 * time.Millisecond)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"NORMAL_OK\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n")
	}))
	defer normal.Close()
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyScoring: config.LatencyScoringConfig{Mode: "active"}, LatencyRecheckDailyBudgetUSD: 0.1}, ResponsesUpstream: []config.UpstreamConfig{
		{Name: "target", ChannelUID: "ch_target", BaseURL: target.URL, ServiceType: "responses", APIKeys: []string{"fixture-target"}, Priority: 1, Status: "active"},
		{Name: "normal", ChannelUID: "ch_normal", BaseURL: normal.URL, ServiceType: "responses", APIKeys: []string{"fixture-normal"}, Priority: 2, Status: "active"},
	}}
	env := newAffinityTestEnv(t, cfg)
	defer env.cleanup()
	trace, err := autopilot.NewTraceStoreWithDB(nil)
	if err != nil {
		t.Fatal(err)
	}
	router := autopilot.NewSmartRouter(nil, nil, trace, env.scheduler.GetConfigManager())
	m := env.scheduler.GetMetricsManagerForRoute(scheduler.ChannelRouteRef{Kind: "responses", ChannelUID: "ch_target"})
	available := func() bool {
		return m.ModelCircuit().IsAvailable("ch_target", metrics.ModelCircuitKeyHash("fixture-target"), "gpt-5")
	}
	// Use the real router before and after isolation. Only the sampled request
	// supplies synthetic trial eligibility, with normal first and target second.
	env.scheduler.SetCandidateFilterProvider(func(ctx context.Context, _ scheduler.ChannelKind, _ string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
		profile, ok := autopilot.RequestProfileFromContext(ctx)
		if !ok {
			t.Fatal("missing request profile")
		}
		if !scheduler.LatencyTrialSampled(ctx) {
			return router.CandidateFilterForWithActual(&profile)
		}
		return func(cs []scheduler.ChannelInfo, _ func(scheduler.ChannelInfo) *config.UpstreamConfig, _ func(scheduler.ChannelInfo, *config.UpstreamConfig) bool) ([]scheduler.ChannelInfo, error) {
			if len(cs) != 2 || cs[0].Route.ChannelUID != "ch_target" || cs[1].Route.ChannelUID != "ch_normal" {
				t.Fatalf("unexpected trial candidates: %v", cs)
			}
			kh := autopilot.KeyHashFromAPIKey("fixture-target")
			cs[0].PinnedKeyIdentity = "kh_" + kh
			cs[0].LatencyRecheck = &scheduler.LatencyRecheckCandidate{Model: "gpt-5", KeyHash: kh, EndpointUID: autopilot.GenerateEndpointUID("ch_target", target.URL, kh), Eligible: true, CostUSD: 0.001, ExpectedCostUSD: 0.001}
			cs[1].LatencyRecheck = &scheduler.LatencyRecheckCandidate{Model: "gpt-5", ComparisonCostUSD: 0.001}
			return []scheduler.ChannelInfo{cs[1], cs[0]}, nil
		}, nil
	})
	var timeouts int
	common.SetLatencyObservationHook(func(id autopilot.LatencyIdentity, cohort autopilot.LatencyCohort, observation autopilot.LatencyObservation) {
		if id.ChannelUID == "ch_target" && observation.Outcome == autopilot.LatencyOutcomeQualifiedTimeout {
			timeouts++
		}
		if !router.ObserveLatency(id, cohort, observation) {
			t.Errorf("observation rejected: %+v", observation)
		}
	})
	defer common.SetLatencyObservationHook(nil)
	// Distinct prompts avoid inheriting trace affinity, which suppresses trials.
	send := func(input string, trial bool, want string, targets, normals int32) {
		t.Helper()
		w := httptest.NewRecorder()
		c := newTestGinContext(w)
		for i := 0; ; i++ {
			id := fmt.Sprintf("%s-%d", input, i)
			h := sha256.Sum256([]byte(id))
			if (int(h[0])*256+int(h[1]) < 655) == trial {
				c.Set("ccx.request_correlation_id", id)
				break
			}
		}
		body := fmt.Sprintf(`{"model":"gpt-5","input":%q,"stream":true,"store":false,"max_output_tokens":16}`, input)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
		if trial {
			c.Request = c.Request.WithContext(common.WithSoftTrialBudgetForTest(c.Request.Context(), 300*time.Millisecond))
		}
		c.Request.Header.Set("Content-Type", "application/json")
		c.Request.Header.Set("X-API-Key", "fixture-proxy")
		responses.Handler(&config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}, env.scheduler.GetConfigManager(), session.NewSessionManager(time.Hour, 10, 10000), env.scheduler)(c)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), want) || targetHits.Load() != targets || normalHits.Load() != normals {
			t.Fatalf("%s: status=%d target=%d normal=%d want=%s", input, w.Code, targetHits.Load(), normalHits.Load(), want)
		}
	}
	send("baseline", false, "TARGET_OK", 1, 0)
	// Three independent failures trip transient isolation. Failed trials have
	// a five-minute cooldown, so only the threshold-crossing attempt is a trial.
	fail.Store(true)
	send("ordinary-one", false, "NORMAL_OK", 2, 1)
	send("ordinary-two", false, "NORMAL_OK", 3, 2)
	if got := m.GetKeyMetrics(target.URL, "fixture-target", "responses"); got == nil || got.FailureCount != 2 || !available() {
		t.Fatalf("expected two failures without isolation: %+v", got)
	}
	send("trial", true, "NORMAL_OK", 4, 3)
	if got := m.GetKeyMetrics(target.URL, "fixture-target", "responses"); !flushed.Load() || timeouts != 1 || got == nil || got.FailureCount != 3 || available() || got.CircuitState != metrics.CircuitStateClosed {
		t.Fatalf("expected model isolation after SSE timeout: flushed=%v timeouts=%d available=%v metrics=%+v", flushed.Load(), timeouts, available(), got)
	}
	fail.Store(false) // Target would succeed if called; no retry may reach it.
	send("after", false, "NORMAL_OK", 4, 4)
}

func TestSoftTrialFlushedHeadersBudgetFailureAndFallback(t *testing.T) {
	var trialHits, normalHits atomic.Int32
	flushed := make(chan struct{}, 1)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trialHits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-Trial-Only", "1")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		flushed <- struct{}{}
		<-r.Context().Done()
	}))
	defer target.Close()
	normal := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		normalHits.Add(1)
		time.Sleep(5 * time.Millisecond)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"FALLBACK_OK\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n")
	}))
	defer normal.Close()
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyRecheckDailyBudgetUSD: 0.1}, ResponsesUpstream: []config.UpstreamConfig{
		{Name: "normal", ChannelUID: "ch_normal", BaseURL: normal.URL, ServiceType: "responses", APIKeys: []string{"fixture-normal"}, Priority: 1, Status: "active"},
		{Name: "target", ChannelUID: "ch_target", BaseURL: target.URL, ServiceType: "responses", APIKeys: []string{"fixture-target", "fixture-target2"}, Priority: 2, Status: "active"},
	}}
	env := newAffinityTestEnv(t, cfg)
	defer env.cleanup()
	env.scheduler.SetCandidateFilterProvider(func(context.Context, scheduler.ChannelKind, string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
		return func(cs []scheduler.ChannelInfo, _ func(scheduler.ChannelInfo) *config.UpstreamConfig, _ func(scheduler.ChannelInfo, *config.UpstreamConfig) bool) ([]scheduler.ChannelInfo, error) {
			for i := range cs {
				v := &scheduler.LatencyRecheckCandidate{Model: "gpt-5", CostUSD: 0.001, ComparisonCostUSD: 0.001, ExpectedCostUSD: 0.001}
				if cs[i].Route.ChannelUID == "ch_target" {
					v.Eligible = true
					v.KeyHash = autopilot.KeyHashFromAPIKey("fixture-target")
					v.EndpointUID = autopilot.GenerateEndpointUID("ch_target", target.URL, v.KeyHash)
					cs[i].PinnedKeyIdentity = "kh_" + v.KeyHash
				}
				cs[i].LatencyRecheck = v
			}
			return cs, nil
		}, nil
	})
	var observed []autopilot.LatencyObservation
	common.SetLatencyObservationHook(func(id autopilot.LatencyIdentity, _ autopilot.LatencyCohort, o autopilot.LatencyObservation) {
		if id.ChannelUID == "ch_target" {
			observed = append(observed, o)
		}
	})
	defer common.SetLatencyObservationHook(nil)
	w := httptest.NewRecorder()
	c := newTestGinContext(w)
	for i := 0; ; i++ {
		id := fmt.Sprintf("flush-budget-%d", i)
		h := sha256.Sum256([]byte(id))
		if int(h[0])*256+int(h[1]) < 655 {
			c.Set("ccx.request_correlation_id", id)
			break
		}
	}
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5","input":"hello","stream":true,"store":false,"max_output_tokens":16}`))
	c.Request = c.Request.WithContext(common.WithSoftTrialBudgetForTest(c.Request.Context(), 500*time.Millisecond))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Request.Header.Set("X-API-Key", "fixture-proxy")
	responses.Handler(&config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}, env.scheduler.GetConfigManager(), session.NewSessionManager(time.Hour, 10, 10000), env.scheduler)(c)
	select {
	case <-flushed:
	default:
		t.Fatal("trial did not receive flushed 200 headers")
	}
	m := env.scheduler.GetMetricsManagerForRoute(scheduler.ChannelRouteRef{Kind: "responses", ChannelUID: "ch_target"})
	got := m.GetKeyMetrics(target.URL, "fixture-target", "responses")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "FALLBACK_OK") || strings.Contains(w.Body.String(), "TRIAL_OK") || w.Header().Get("X-Trial-Only") != "" || trialHits.Load() != 1 || normalHits.Load() != 1 {
		t.Fatalf("response=%d %s headers=%v, trial=%d normal=%d", w.Code, w.Body.String(), w.Header(), trialHits.Load(), normalHits.Load())
	}
	if got == nil || got.FailureCount != 1 || got.SuccessCount != 0 || got.ConsecutiveFailures != 1 || got.CircuitState != metrics.CircuitStateClosed || !m.ModelCircuit().IsAvailable("ch_target", metrics.ModelCircuitKeyHash("fixture-target"), "gpt-5") {
		t.Fatalf("trial failure/breaker attribution=%+v", got)
	}
	rows := env.scheduler.GetChannelLogStore(scheduler.ChannelKindResponses).GetByCorrelation(common.EnsureRequestCorrelation(c))
	if len(rows) != 2 || rows[0].AttemptSeq != 1 || rows[1].AttemptSeq != 2 || rows[1].AttemptKind != "channel_fallback" || rows[1].RetryOfRequestID != rows[0].RequestID || !rows[1].RequestTerminal {
		t.Fatalf("trial/fallback attempt chain: %+v", rows)
	}
	normalMetrics := m.GetKeyMetrics(normal.URL, "fixture-normal", "responses")
	if normalMetrics == nil || normalMetrics.SuccessCount != 1 || normalMetrics.FailureCount != 0 {
		t.Fatalf("fallback attribution=%+v", normalMetrics)
	}
	if len(observed) != 1 || observed[0].Outcome != autopilot.LatencyOutcomeQualifiedTimeout || observed[0].WaitBudgetMs != 500 {
		t.Fatalf("flushed HTTP200 without content must produce budget timeout evidence, got %+v", observed)
	}
	var ledger struct {
		Reserved        int64 `json:"reservedMicroUSD"`
		PendingOrFailed int   `json:"pendingOrFailed"`
	}
	data, err := os.ReadFile(filepath.Join(env.scheduler.GetConfigManager().StateDirectory(), "latency-recheck-budget.json"))
	if err != nil || json.Unmarshal(data, &ledger) != nil || ledger.Reserved != 1000 || ledger.PendingOrFailed != 1 {
		t.Fatalf("trial ledger=%s err=%v", data, err)
	}
}

func TestSoftTrialResponsesHTTP(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		reason   string
		backup   bool
		disabled bool
	}{
		{name: "success", status: 200}, {name: "overload", status: 503}, {name: "rate_limit", status: 429},
		{name: "single_key_backup_url", status: 503, backup: true},
		{name: "incomplete", status: 200, reason: "upstream_error"}, {name: "output_limit", status: 200, reason: "max_output_tokens"},
		{name: "disabled", status: 200, disabled: true},
	} {
		status := tc.status
		t.Run(tc.name, func(t *testing.T) {
			var normalHits, trialHits atomic.Int32
			writeStream := func(w http.ResponseWriter, text, reason string) {
				// The production observer discards sub-millisecond first-content timings.
				time.Sleep(5 * time.Millisecond)
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"role\":\"assistant\"}}\n\n")
				fmt.Fprintf(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"content_index\":0,\"delta\":%q}\n\n", text)
				item := fmt.Sprintf(`{"id":"msg_fixture","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":%q}]}`, text)
				fmt.Fprintf(w, "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":%s}\n\n", item)
				if reason != "" {
					fmt.Fprintf(w, "event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"resp_fixture\",\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":%q},\"output\":[%s]}}\n\n", reason, item)
					return
				}
				fmt.Fprintf(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_fixture\",\"status\":\"completed\",\"output\":[%s]}}\n\n", item)
			}
			normal := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				normalHits.Add(1)
				if tc.backup {
					w.WriteHeader(http.StatusServiceUnavailable)
					fmt.Fprint(w, `{"error":{"message":"temporary upstream failure","type":"server_error"}}`)
					return
				}
				writeStream(w, "NORMAL_OK", "")
			}))
			defer normal.Close()
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				trialHits.Add(1)
				w.Header().Set("X-Trial-Only", "1")
				if status != 200 {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(status)
					fmt.Fprint(w, `{"error":{"message":"temporary upstream failure","type":"server_error"}}`)
					return
				}
				writeStream(w, "TRIAL_OK", tc.reason)
			}))
			defer target.Close()
			backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { writeStream(w, "BACKUP_OK", "") }))
			defer backup.Close()
			cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyRecheckDailyBudgetUSD: 0.1}, ResponsesUpstream: []config.UpstreamConfig{
				{Name: "normal", ChannelUID: "ch_normal", BaseURL: normal.URL, ServiceType: "responses", APIKeys: []string{"fixture-normal"}, Priority: 1, Status: "active"},
				{Name: "target", ChannelUID: "ch_target", BaseURL: target.URL, ServiceType: "responses", APIKeys: []string{"fixture-target", "fixture-target2"}, Priority: 2, Status: "active"},
			}}
			if tc.backup {
				cfg.ResponsesUpstream[1].APIKeys = []string{"fixture-target"}
				cfg.ResponsesUpstream[1].BaseURLs = []string{target.URL, backup.URL}
			}
			if tc.disabled {
				cfg.AutopilotRouting.LatencyRecheckDailyBudgetUSD = 0
			}
			env := newAffinityTestEnv(t, cfg)
			defer env.cleanup()
			env.scheduler.SetCandidateFilterProvider(func(context.Context, scheduler.ChannelKind, string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
				return func(cs []scheduler.ChannelInfo, _ func(scheduler.ChannelInfo) *config.UpstreamConfig, _ func(scheduler.ChannelInfo, *config.UpstreamConfig) bool) ([]scheduler.ChannelInfo, error) {
					for i := range cs {
						v := &scheduler.LatencyRecheckCandidate{Model: "gpt-5", CostUSD: 0.001, ComparisonCostUSD: 0.001, ExpectedCostUSD: 0.001}
						if cs[i].Route.ChannelUID == "ch_target" {
							v.Eligible = true
							v.KeyHash = autopilot.KeyHashFromAPIKey("fixture-target")
							v.EndpointUID = autopilot.GenerateEndpointUID("ch_target", target.URL, v.KeyHash)
							cs[i].PinnedKeyIdentity = "kh_" + v.KeyHash
						}
						cs[i].LatencyRecheck = v
					}
					return cs, nil
				}, nil
			})
			var sampled []string
			common.SetLatencyObservationHook(func(id autopilot.LatencyIdentity, _ autopilot.LatencyCohort, _ autopilot.LatencyObservation) {
				sampled = append(sampled, id.ChannelUID)
			})
			t.Cleanup(func() { common.SetLatencyObservationHook(nil) })
			w := httptest.NewRecorder()
			c := newTestGinContext(w)
			for i := 0; ; i++ {
				id := fmt.Sprintf("fixture-%d", i)
				h := sha256.Sum256([]byte(id))
				if int(h[0])*256+int(h[1]) < 655 {
					c.Set("ccx.request_correlation_id", id)
					break
				}
			}
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5","input":"hello","stream":true,"store":false,"max_output_tokens":16}`))
			c.Request.Header.Set("Content-Type", "application/json")
			c.Request.Header.Set("X-API-Key", "fixture-proxy")
			responses.Handler(&config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}, env.scheduler.GetConfigManager(), session.NewSessionManager(time.Hour, 10, 10000), env.scheduler)(c)
			wantBody, wantSample, wantNormal := "NORMAL_OK", "ch_normal", int32(1)
			if status == 200 {
				wantBody, wantSample, wantNormal = "TRIAL_OK", "ch_target", 0
			}
			if tc.backup {
				wantBody, wantSample, wantNormal = "BACKUP_OK", "ch_target", 1
			}
			wantTrial := int32(1)
			if tc.disabled {
				wantTrial, wantNormal, wantBody, wantSample = 0, 1, "NORMAL_OK", "ch_normal"
			}
			if tc.reason != "" {
				wantSample = ""
				if !strings.Contains(w.Body.String(), "event: response.incomplete") || !strings.Contains(w.Body.String(), tc.reason) {
					t.Fatal("incomplete terminal missing")
				}
			}
			if w.Code != 200 || !strings.Contains(w.Body.String(), wantBody) || trialHits.Load() != wantTrial || normalHits.Load() != wantNormal || strings.Join(sampled, ",") != wantSample {
				t.Fatalf("response=%d %s, trial=%d normal=%d sample=%v", w.Code, w.Body.String(), trialHits.Load(), normalHits.Load(), sampled)
			}
			if status != 200 && w.Header().Get("X-Trial-Only") != "" {
				t.Fatal("trial header leaked")
			}
		})
	}
}
