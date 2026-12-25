package common_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/BenedictKing/ccx/internal/handlers/chat"
	"github.com/BenedictKing/ccx/internal/metrics"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/handlers/responses"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
)

// Exercise production candidate generation rather than injecting a preferred route.
func TestLatencyDispatchThroughSmartRouter(t *testing.T) {
	for _, kind := range []string{"responses", "chat", "same-route", "same-route-retry", "active-key", "native-chat", "budget-rejected", "timed-provider", "unverified", "bound-endpoint", "trial-disabled", "legacy-chat", "expired-target"} {
		t.Run(kind, func(t *testing.T) {
			const model = "sample-any-model"
			blocked := kind == "legacy-chat" || kind == "trial-disabled" || kind == "budget-rejected" || kind == "timed-provider" || kind == "unverified"
			same := strings.HasPrefix(kind, "same-route") || kind == "active-key"
			retry := kind == "same-route-retry"
			nativeChat := kind == "native-chat"
			var hits atomic.Int32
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
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := hits.Add(1)
				var b map[string]any
				if nativeChat {
					if json.NewDecoder(r.Body).Decode(&b) != nil || b["model"] != model || b["store"] != false || b["max_tokens"] != float64(16) || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer fixture-second" {
						t.Error("native chat contract")
					}
					time.Sleep(5 * time.Millisecond)
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprint(w, `data: {"id":"test","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"TRIAL_OK"},"finish_reason":null}]}

data: {"id":"test","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]

`)
					return
				}
				if json.NewDecoder(r.Body).Decode(&b) != nil || b["model"] != model || b["store"] != false || b["stream"] != true || b["max_output_tokens"] != float64(16) || r.URL.Path != "/v1/responses" {
					t.Errorf("bad wire contract path=%s store=%v max=%v", r.URL.Path, b["store"], b["max_output_tokens"])
				}
				if retry && n == 2 {
					if r.Header.Get("Authorization") != "Bearer fixture-first" {
						t.Error("failed trial key reused")
					}
					writeStream(w, "TRIAL_OK", "")
					return
				}
				if blocked {
					if r.Header.Get("Authorization") != "Bearer fixture-first" {
						t.Error("unexpected trial")
					}
					writeStream(w, "TRIAL_OK", "")
					return
				}
				if r.Header.Get("Authorization") != "Bearer fixture-second" {
					t.Error("expected second key on wire")
				}
				if retry {
					w.WriteHeader(503)
					fmt.Fprint(w, `{"error":{"message":"temporary upstream failure","type":"server_error"}}`)
					return
				}
				writeStream(w, "TRIAL_OK", "")
			}))
			defer server.Close()
			wrong := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Errorf("measured route bypassed: first endpoint received key %q", r.Header.Get("Authorization"))
				writeStream(w, "WRONG_FIRST_ENDPOINT", "")
			}))
			defer wrong.Close()
			price := 1.0
			cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyRecheckDailyBudgetUSD: 1}, UpstreamModelCapabilities: map[string]config.UpstreamModelCapability{model: {Pricing: &config.ModelPricing{Unit: "per_1m_tokens_usd", Currency: "USD", InputCacheMissPrice: &price, OutputPrice: &price}}}}
			profiles, err := autopilot.NewModelProfileStore(filepath.Join(t.TempDir(), "profiles.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer profiles.Close()
			for i := 0; i < 2; i++ {
				name := fmt.Sprintf("route-%d", i)
				u := config.UpstreamConfig{Name: name, ChannelUID: name, Status: "active", Priority: i + 1, BaseURL: server.URL, APIKeys: []string{[]string{"fixture-first", "fixture-second"}[i]}, ServiceType: "responses", CostMultiplier: &price, LogicalChannelUID: "logical-" + name, AccountUID: "account-" + name}
				if kind == "chat" || kind == "legacy-chat" {
					ch := u
					ch.ChannelUID = "chat-" + name
					ch.ServiceType = "openai"
					cfg.ChatUpstream = append(cfg.ChatUpstream, ch)
					cfg.LogicalChannels = append(cfg.LogicalChannels, config.LogicalChannel{LogicalChannelUID: u.LogicalChannelUID, AccountUID: u.AccountUID, BaseURLs: []string{server.URL}, ProtocolModelPreferences: config.ProtocolModelPreferences{"responses": {model}}})
				}
				if same && i == 0 {
					u.APIKeys = append(u.APIKeys, "fixture-second")
					if err := profiles.Upsert(&autopilot.ModelProfile{ChannelUID: name, ChannelKind: "responses", ModelID: model, MetricsKey: metrics.GenerateMetricsIdentityKey(u.BaseURL, u.APIKeys[1], "responses"), ServiceType: "responses", ProbeSuccess: true, Source: "capability_test"}); err != nil {
						t.Fatal(err)
					}
				}
				if kind == "timed-provider" {
					u.ProviderID = "deepseek"
				}
				if nativeChat {
					u.ServiceType = "openai"
					cfg.ChatUpstream = append(cfg.ChatUpstream, u)
					if err := profiles.Upsert(&autopilot.ModelProfile{ChannelUID: name, ChannelKind: "chat", ModelID: model, MetricsKey: metrics.GenerateMetricsIdentityKey(u.BaseURL, u.APIKeys[0], u.ServiceType), ServiceType: u.ServiceType, ProbeSuccess: true, Source: "capability_test"}); err != nil {
						t.Fatal(err)
					}
					continue
				}
				if kind == "bound-endpoint" && i == 1 {
					u.BaseURLs = []string{wrong.URL, server.URL}
					u.BaseURL = wrong.URL
					u.APIKeyConfigs = []config.APIKeyConfig{{Key: u.APIKeys[0], BaseURL: server.URL}}
				}
				cfg.ResponsesUpstream = append(cfg.ResponsesUpstream, u)
				if kind == "unverified" || same && i == 1 && kind != "active-key" {
					continue
				}
				if err := profiles.Upsert(&autopilot.ModelProfile{ChannelUID: name, ChannelKind: "responses", ModelID: model, MetricsKey: metrics.GenerateMetricsIdentityKey(server.URL, u.APIKeys[0], "responses"), ServiceType: "responses", ProbeSuccess: true, Source: "capability_test"}); err != nil {
					t.Fatal(err)
				}
			}
			if kind == "active-key" {
				cfg.AutopilotRouting.LatencyRecheckDailyBudgetUSD = 0
				cfg.AutopilotRouting.LatencyScoring.Mode = "active"
				cfg.ResponsesUpstream[0].BaseURL = wrong.URL
				cfg.ResponsesUpstream[0].BaseURLs = []string{wrong.URL, server.URL}
				cfg.ResponsesUpstream[0].APIKeyConfigs = []config.APIKeyConfig{{Key: "fixture-first", BaseURL: wrong.URL}, {Key: "fixture-second", BaseURL: server.URL}}
				cfg.ResponsesUpstream[1].APIKeys = []string{"fixture-third"}
			}
			if kind == "budget-rejected" {
				cfg.AutopilotRouting.LatencyRecheckDailyBudgetUSD = 0.00001
			}
			if kind != "legacy-chat" && kind != "responses" && kind != "active-key" {
				cfg.AutopilotRouting.LatencyRecheck = &config.LatencyRecheckConfig{Enabled: true, DailyBudgetUSD: cfg.AutopilotRouting.LatencyRecheckDailyBudgetUSD, SamplePercent: 100}
			}
			if kind == "expired-target" {
				cfg.AutopilotRouting.LatencyScoring.MaxSampleAgeMinutes = 1
			}
			if kind == "trial-disabled" {
				if err := json.Unmarshal([]byte(`{"latencyRecheck":{"enabled":false}}`), &cfg.AutopilotRouting); err != nil {
					t.Fatal(err)
				}
			}
			env := newAffinityTestEnv(t, cfg)
			defer env.cleanup()
			cm := env.scheduler.GetConfigManager()
			sr := autopilot.NewSmartRouter(nil, nil, nil, cm)
			sr.SetModelProfileStore(profiles)
			env.scheduler.SetCandidateFilterProvider(func(ctx context.Context, k scheduler.ChannelKind, m string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
				p, ok := autopilot.RequestProfileFromContext(ctx)
				if !ok {
					t.Fatal("missing request profile")
				}
				p.LatencyTrialSampled = scheduler.LatencyTrialSampled(ctx)
				if kind == "active-key" {
					for i, u := range cfg.ResponsesUpstream {
						for _, key := range u.APIKeys {
							if key == "fixture-second" {
								u.BaseURL = server.URL
							}
							kh := autopilot.KeyHashFromAPIKey(key)
							id, g, ok := autopilot.StreamingLatencyIdentity(&p, u.ChannelUID, "responses", autopilot.GenerateEndpointUID(u.ChannelUID, u.BaseURL, kh), kh, model, "")
							if !ok {
								t.Fatal("profile")
							}
							ms := int64(12000 + i)
							if key == "fixture-second" {
								ms = 10
							}
							for j := 0; j < 12; j++ {
								sr.ObserveLatency(id, g, autopilot.LatencyObservation{FirstContentMs: ms, At: time.Now(), Outcome: autopilot.LatencyOutcomeSuccess})
							}
						}
					}
				}
				if kind == "expired-target" {
					u := cfg.ResponsesUpstream[1]
					kh := autopilot.KeyHashFromAPIKey(u.APIKeys[0])
					id, g, ok := autopilot.StreamingLatencyIdentity(&p, u.ChannelUID, "responses", autopilot.GenerateEndpointUID(u.ChannelUID, u.BaseURL, kh), kh, model, "")
					if !ok {
						t.Fatal("invalid sample identity")
					}
					for i := 0; i < 12; i++ {
						sr.ObserveLatency(id, g, autopilot.LatencyObservation{FirstContentMs: 100, At: time.Now().Add(-2 * time.Minute), Outcome: autopilot.LatencyOutcomeSuccess})
					}
				}
				return sr.CandidateFilterForWithActual(&p)
			})
			var sampled []string
			common.SetLatencyObservationHook(func(id autopilot.LatencyIdentity, g autopilot.LatencyCohort, v autopilot.LatencyObservation) {
				if sr.ObserveLatency(id, g, v) {
					sampled = append(sampled, id.ChannelUID)
				}
			})
			defer common.SetLatencyObservationHook(nil)
			w := httptest.NewRecorder()
			c := newTestGinContext(w)
			for i := 0; i < 10000; i++ {
				id := fmt.Sprintf("fixture-%d", i)
				h := sha256.Sum256([]byte(id))
				if int(h[0])*256+int(h[1]) < 655 {
					c.Set("ccx.request_correlation_id", id)
					break
				}
			}
			body := `{"model":"sample-any-model","input":"hello","stream":true,"store":false,"max_output_tokens":16}`
			path := "/v1/responses"
			e := &config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}
			if nativeChat || kind == "chat" || kind == "legacy-chat" {
				body = `{"model":"sample-any-model","messages":[{"role":"user","content":"hello"}],"stream":true,"store":false,"max_tokens":16}`
				path = "/v1/chat/completions"
			}
			c.Request = httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
			c.Request.Header.Set("Content-Type", "application/json")
			c.Request.Header.Set("X-API-Key", "fixture-proxy")
			if nativeChat || kind == "chat" || kind == "legacy-chat" {
				chat.Handler(e, cm, env.scheduler)(c)
			} else {
				responses.Handler(e, cm, session.NewSessionManager(time.Hour, 10, 10000), env.scheduler)(c)
			}
			want := int32(1)
			sample := "route-1"
			if blocked || same {
				sample = "route-0"
			}
			if retry {
				want = 2
			}
			if hits.Load() != want || w.Code != 200 || !strings.Contains(w.Body.String(), "TRIAL_OK") || strings.Join(sampled, ",") != sample {
				t.Fatalf("hits=%d status=%d sample=%v", hits.Load(), w.Code, sampled)
			}
		})
	}
}
