package common_test

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/chat"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/handlers/responses"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
)

func TestGlobalKeyVisibleLatencyChangesNextOutbound(t *testing.T) {
	now := time.Now()
	for _, tt := range []struct{ mode, preference, want, variant string }{
		{"active", "balanced", "fast", ""}, {"active", "quality_first", "fast", ""}, {"active", "cost_first", "slow", ""}, {"shadow", "balanced", "slow", ""}, {"", "balanced", "slow", ""}, {"off", "balanced", "slow", ""},
		{"active", "balanced", "slow", "previous_response_id"}, {"active", "balanced", "slow", "conversation"}, {"active", "balanced", "fast", "gzip"},
		{"active", "balanced", "fast", "chat"}, {"active", "balanced", "slow", "chat-truncated"}, {"active", "balanced", "slow", "chat-no-terminal"},
	} {
		t.Run(tt.mode+"/"+tt.preference+"/"+tt.variant, func(t *testing.T) {
			tries := make(chan string, 32)
			isChat := strings.HasPrefix(tt.variant, "chat")
			excluded := tt.variant == "previous_response_id" || tt.variant == "conversation" || tt.variant == "chat-truncated" || tt.variant == "chat-no-terminal"
			endpoint := func(name string) *httptest.Server {
				v := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					tries <- name + ":" + strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
					w.Header().Set("Content-Type", "text/event-stream")
					var out io.Writer = w
					reasoning := "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"thinking\"}\n\n"
					text := "data: {\"type\":\"response.output_text.delta\",\"delta\":\"visible\"}\n\n"
					ending := "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
					if isChat {
						reasoning = "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\n"
						text = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"visible\"}}]}\n\n"
						ending = "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
					}
					if tt.variant == "gzip" {
						w.Header().Set("Content-Encoding", "gzip")
						zw := gzip.NewWriter(w)
						defer zw.Close()
						out = zw
					}
					if tt.variant == "chat-no-terminal" {
						ending = ""
					}
					if tt.variant == "chat-truncated" {
						w.Header().Set("Content-Length", strconv.Itoa(len(reasoning)+len(text)+len(ending)+100))
					}
					fmt.Fprint(out, reasoning)
					if z, ok := out.(*gzip.Writer); ok {
						_ = z.Flush()
					}
					w.(http.Flusher).Flush()
					time.Sleep(5 * time.Millisecond)
					fmt.Fprint(out, text+ending)
				}))
				t.Cleanup(v.Close)
				return v
			}
			slow, fast := endpoint("slow"), endpoint("fast")
			on := true
			low, high, cap := .05, .10, 1.10
			cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{ManualOrderEnabled: &on, GlobalKeyLatencyScoring: config.LatencyScoringConfig{Mode: tt.mode}}, ResponsesUpstream: []config.UpstreamConfig{
				{Name: "slow", ChannelUID: "global-test-slow", ServiceType: "responses", Priority: 1, BaseURL: slow.URL, APIKeys: []string{"fixture-slow"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "fixture-slow", RelativePrice: &low}}},
				{Name: "fast", ChannelUID: "global-test-fast", ServiceType: "responses", Priority: 2, BaseURL: fast.URL, APIKeys: []string{"fixture-fast"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "fixture-fast", RelativePrice: &high}}, DisabledAPIKeys: []config.DisabledKeyInfo{{Key: "unused-price-scale", Reason: "manual", Config: &config.APIKeyConfig{RelativePrice: &cap}}}},
			}}
			if isChat {
				cfg.ChatUpstream = cfg.ResponsesUpstream
				cfg.ResponsesUpstream = nil
				for i := range cfg.ChatUpstream {
					cfg.ChatUpstream[i].ServiceType = "openai"
				}
			}
			env := newAffinityTestEnv(t, cfg)
			defer env.cleanup()
			cm := env.scheduler.GetConfigManager()
			setStatus := cm.SetResponsesChannelStatus
			if isChat {
				setStatus = cm.SetChatChannelStatus
			}
			if err := setStatus(1, "active"); err != nil {
				t.Fatal(err)
			}
			router := autopilot.NewSmartRouter(nil, nil, nil, cm)
			var decision *scheduler.GlobalKeyLatencyTrace
			common.SetSchedulerDecisionHook(func(_ string, trace *scheduler.SelectionTrace) {
				decision = autopilot.NormalizeSelectionTrace(trace).GlobalKeyLatency
			})
			t.Cleanup(func() { common.SetSchedulerDecisionHook(nil) })
			var samples, legacy int
			common.SetLatencyObservationHook(func(id autopilot.LatencyIdentity, co autopilot.LatencyCohort, o autopilot.LatencyObservation) {
				if o.FirstContentMs > 0 {
					legacy++
				}
				if o.FirstVisibleTextMs <= 0 {
					return
				}
				samples++
				// Keep real producer, binding and downstream checks; inject the test delay
				// instead of blocking the test for a business-scale 40 seconds per request.
				if o.FirstVisibleTextMs < 4 {
					t.Errorf("reasoning counted as visible text: %+v", o)
				}
				o.At = now
				if id.KeyHash == autopilot.KeyHashFromAPIKey("fixture-slow") {
					o.FirstVisibleTextMs = 40100
				} else {
					o.FirstVisibleTextMs = 10000
				}
				router.ObserveLatency(id, co, o)
			})
			defer common.SetLatencyObservationHook(nil)
			env.scheduler.SetCandidateFilterProvider(func(ctx context.Context, _ scheduler.ChannelKind, _ string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
				profile, _ := autopilot.RequestProfileFromContext(ctx)
				filter, _ := router.CandidateFilterForWithActual(&profile)
				return filter, func(string) string { return "fixture-trace" }
			})
			handler := responses.Handler(&config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}, cm, session.NewSessionManager(time.Hour, 10, 10000), env.scheduler)
			if isChat {
				handler = chat.Handler(&config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}, cm, env.scheduler)
			}
			call := func(channel, preference, want, id string) {
				decision = nil
				w := httptest.NewRecorder()
				g := newTestGinContext(w)
				body := `{"model":"sample-any-model","input":"hello world","stream":true,"store":false,"max_output_tokens":16}`
				path := "/v1/responses"
				if isChat {
					path = "/v1/chat/completions"
					body = `{"model":"sample-any-model","messages":[{"role":"user","content":"hello world"}],"stream":true,"max_tokens":16}`
				}
				if channel != "" && (tt.variant == "previous_response_id" || tt.variant == "conversation") {
					body = strings.TrimSuffix(body, "}") + `,"` + tt.variant + `":"fixture-state"}`
				}
				g.Request = httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
				if tt.variant == "gzip" {
					g.Request.Header.Set("Accept-Encoding", "gzip")
				}

				g.Request.Header.Set("Content-Type", "application/json")
				g.Request.Header.Set("X-API-Key", "fixture-proxy")
				g.Request.Header.Set("X-Cost-Preference", preference)
				g.Request.Header.Set("Session_id", id)
				if channel != "" {
					g.Request.Header.Set("X-Channel", channel)
				}
				handler(g)
				if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "visible") {
					t.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
				}
				if len(tries) != 1 {
					t.Fatalf("expected exactly one actual send, got %d", len(tries))
				}
				if v := <-tries; v != want+":fixture-"+want {
					t.Fatalf("actual=%s want=%s", v, want)
				}
			}
			call("", tt.preference, "slow", "fixture-incumbent")
			beforeSamples, beforeLegacy := samples, legacy
			for i := 0; i < 8; i++ {
				call("slow", "balanced", "slow", "fixture-training")
				call("fast", "balanced", "fast", "fixture-training")
			}
			if excluded && (samples != beforeSamples || !isChat && legacy < beforeLegacy+16) {
				t.Errorf("ineligible traffic visible=%d, legacy=%d", samples-beforeSamples, legacy-beforeLegacy)
			}
			call("", tt.preference, tt.want, "fixture-independent")
			if excluded || tt.mode == "off" || tt.preference == "cost_first" {
				if decision != nil {
					t.Fatalf("unused live score read: %+v", decision)
				}
			} else if decision == nil || !decision.WinnerChanged || decision.QualifiedRows != 2 || decision.Applied != (tt.mode == "active") {
				t.Fatalf("invalid comparison: %+v", decision)
			}
			if !excluded && tt.mode == "active" && tt.preference == "balanced" {
				call("", tt.preference, "slow", "fixture-incumbent")
				if decision == nil || decision.WinnerChanged || !decision.WithoutPreferenceWinnerChanged {
					t.Fatalf("invalid affinity comparison: %+v", decision)
				}
			}
		})
	}
}
