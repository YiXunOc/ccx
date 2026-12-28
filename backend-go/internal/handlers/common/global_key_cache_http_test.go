package common_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/responses"
	"github.com/BenedictKing/ccx/internal/keypool"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/ratelimit"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
)

func TestGlobalKeyCacheProofChangesOutbound(t *testing.T) {
	for _, tc := range []struct {
		name           string
		cached, mapped bool
		want           string
		change         string
	}{
		{"reported", true, false, "B", ""},
		{"missing", false, false, "A", ""},
		{"mapped_reported", true, true, "B", ""},
		{"mapped_missing", false, true, "A", ""},
		{"mapped_changed_input", true, true, "A", "input"},
		{"mapped_changed_config", true, true, "A", "verbosity"},
		{"mapped_changed_endpoint", true, true, "A", "endpoint"},
		{"mapped_limited_key", true, true, "A", "limit"},
		{"mapped_open_model_circuit", true, true, "A", "circuit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rejectA atomic.Bool
			rejectA.Store(true)
			attempts := make(chan string, 8)
			payloads := make(chan string, 8)
			endpoint := func(name string) *httptest.Server {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					attempts <- name
					wire, _ := io.ReadAll(r.Body)
					payloads <- string(wire)
					if name == "B" && tc.mapped && !strings.Contains(string(wire), `"model":"mapped-any-model"`) {
						t.Errorf("B did not receive the configured mapped model")
					}
					if name == "B" && tc.mapped && !strings.Contains(string(wire), `"verbosity":"low"`) {
						t.Errorf("B did not receive the provider-normalized verbosity")
					}
					w.Header().Set("Content-Type", "application/json")
					if name == "A" && rejectA.Load() {
						w.WriteHeader(502)
						fmt.Fprint(w, `{"error":{"message":"temporary upstream failure"}}`)
						return
					}
					cached := 0
					if name == "B" && tc.cached {
						cached = 128
					}
					fmt.Fprintf(w, `{"id":"resp_fixture","object":"response","model":"sample-any-model","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok","annotations":[]}]}],"usage":{"input_tokens":256,"input_tokens_details":{"cached_tokens":%d},"output_tokens":8,"total_tokens":264}}`, cached)
				}))
				t.Cleanup(srv.Close)
				return srv
			}
			a, b := endpoint("A"), endpoint("B")
			alternate := endpoint("B-alternate")
			on := true
			low, near, high := 0.0, 8.0, 100.0
			cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{ManualOrderEnabled: &on}, ResponsesUpstream: []config.UpstreamConfig{
				{Name: "A", ChannelUID: "ch_A", ServiceType: "responses", Priority: 1, Status: "active", BaseURL: a.URL, APIKeys: []string{"alpha"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "alpha", RelativePrice: &low}}},
				{Name: "B", ChannelUID: "ch_B", ServiceType: "responses", Priority: 2, Status: "active", BaseURL: b.URL, APIKeys: []string{"beta", "gamma"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "beta", RelativePrice: &near}, {Key: "gamma", RelativePrice: &high}}},
			}}
			if tc.mapped {
				cfg.ResponsesUpstream[1].ModelMapping = map[string]string{"sample-any-model": "mapped-any-model"}
				cfg.ResponsesUpstream[1].TextVerbosity = "low"
			}
			if tc.change == "limit" {
				// Pricing alone intentionally does not activate the per-Key limiter lane.
				cfg.ResponsesUpstream[1].APIKeyConfigs[0].RateLimitRPM = 60
			}
			env := newAffinityTestEnv(t, cfg)
			defer env.cleanup()
			cm := env.scheduler.GetConfigManager()
			router := autopilot.NewSmartRouter(nil, nil, nil, cm)
			env.scheduler.SetCandidateFilterProvider(func(ctx context.Context, _ scheduler.ChannelKind, _ string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
				p, _ := autopilot.RequestProfileFromContext(ctx)
				return router.CandidateFilterForWithActual(&p)
			})
			handler := responses.Handler(&config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}, cm, session.NewSessionManager(time.Hour, 10, 10000), env.scheduler)
			send := func(input string) string {
				w := httptest.NewRecorder()
				g := newTestGinContext(w)
				g.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(fmt.Sprintf(`{"model":"sample-any-model","input":[{"role":"user","content":[{"type":"input_text","text":%q}]}],"store":false,"max_output_tokens":16}`, input)))
				g.Request.Header.Set("Content-Type", "application/json")
				g.Request.Header.Set("X-API-Key", "fixture-proxy")
				g.Request.Header.Set("X-Cost-Preference", "cost_first")
				g.Request.Header.Set("Session_id", "cache-fixture-session")
				handler(g)
				if w.Code != 200 {
					t.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
				}
				var got []string
				for len(attempts) > 0 {
					got = append(got, <-attempts)
				}
				return strings.Join(got, ",")
			}
			if got := send("hello"); got != "A,B" {
				t.Fatalf("first outbound=%s", got)
			}
			rejectA.Store(false)
			input := "hello"
			switch tc.change {
			case "input":
				input = "different input"
			case "verbosity":
				high := "high"
				if _, err := cm.UpdateResponsesUpstream(1, config.UpstreamUpdate{TextVerbosity: &high}); err != nil {
					t.Fatal(err)
				}
			case "endpoint":
				url := alternate.URL
				if _, err := cm.UpdateResponsesUpstream(1, config.UpstreamUpdate{BaseURL: &url, BaseURLs: []string{url}}); err != nil {
					t.Fatal(err)
				}
			case "limit":
				lm := ratelimit.NewManager()
				t.Cleanup(lm.Stop)
				env.scheduler.SetRateLimitManager(lm)
				env.scheduler.MarkLimiterScopeCooldown(scheduler.ChannelKindResponses, 1, keypool.LimiterScopeFor("beta", config.APIKeyConfig{}), time.Minute)
			case "circuit":
				route := scheduler.ChannelRouteRef{Kind: "responses", Index: 1, ChannelUID: "ch_B"}
				env.scheduler.GetMetricsManagerForRoute(route).ModelCircuit().RecordModelForcedFailure("ch_B", metrics.ModelCircuitKeyHash("beta"), "mapped-any-model", "fixture model fault")
			}
			if got := send(input); got != tc.want {
				close(payloads)
				var body []string
				for s := range payloads {
					body = append(body, s)
				}
				t.Fatalf("second outbound=%s, want %s, wire=%q", got, tc.want, body)
			}
		})
	}
}
