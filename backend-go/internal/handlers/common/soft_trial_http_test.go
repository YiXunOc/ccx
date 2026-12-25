package common_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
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
