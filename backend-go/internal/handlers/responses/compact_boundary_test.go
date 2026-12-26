package responses

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

func TestCompactHandlerManualOrderUsesLastKeyForQuality(t *testing.T) {
	wire := make(chan string, 4)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wire <- r.Header.Get("Authorization")
		_, _ = io.WriteString(w, `{"id":"ok","output":[]}`)
	}))
	defer upstream.Close()
	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "compact", BaseURL: upstream.URL, ServiceType: "responses", Status: "active", APIKeys: []string{"sk-cheap", "sk-expensive"}}})
	cm := sch.GetConfigManager()
	if err := cm.SetManualOrderEnabled(true); err != nil {
		t.Fatal(err)
	}
	if err := cm.SetCostPreferenceMode("quality_first"); err != nil {
		t.Fatal(err)
	}
	w := performCompactRequest(t, router, `{"model":"A","input":"hello"}`)
	if w.Code != http.StatusOK || len(wire) != 1 {
		t.Fatalf("status=%d calls=%d body=%s", w.Code, len(wire), w.Body)
	}
	if got := <-wire; got != "Bearer sk-expensive" {
		t.Fatalf("wire key=%s", got)
	}
}

func TestCompactHandler_KeyBoundEndpoint(t *testing.T) {
	for _, mode := range []string{"native", "local", "local-v2"} {
		t.Run(mode, func(t *testing.T) {
			const key = "sk-bound"
			primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Error("selected key reached the default endpoint")
				http.Error(w, "wrong endpoint", http.StatusBadRequest)
			}))
			defer primary.Close()
			wire := make(chan string, 2)
			bound := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wire <- r.URL.Path + " " + r.Header.Get("Authorization")
				if mode == "native" {
					_, _ = io.WriteString(w, `{"id":"ok","output":[]}`)
				} else {
					_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"role":"assistant","content":"summary"},"finish_reason":"stop"}]}`)
				}
			}))
			defer bound.Close()
			service, path := "openai", "/v1/chat/completions"
			if mode == "native" {
				service, path = "responses", "/v1/responses/compact"
			}
			router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{
				Name: "bound", BaseURL: primary.URL, BaseURLs: []string{primary.URL, bound.URL}, ServiceType: service, Status: "active",
				APIKeys: []string{key}, APIKeyConfigs: []config.APIKeyConfig{{Key: key, BaseURL: bound.URL, AvailableModels: []string{"B"}}},
				ModelMapping: map[string]string{"A": "B"},
			}})
			// Closing the default endpoint's key circuit must not preclude a bound send.
			manager := sch.GetResponsesMetricsManager()
			for _, id := range []string{"a", "b", "c"} {
				lease, ok := manager.AcquireKeyRecoveryLease(primary.URL, key, service, id, "B")
				if !ok {
					t.Fatalf("lease %s was denied", id)
				}
				manager.SettleKeyRecoveryLease(lease, false, metrics.FailureClassTransient)
			}
			var w *httptest.ResponseRecorder
			if mode == "local-v2" {
				w = performResponsesHandlerRequest(t, router, `{"model":"A","input":[{"type":"message","role":"user","content":"hello"},{"type":"compaction_trigger"}]}`)
			} else {
				w = performCompactRequest(t, router, `{"model":"A","input":"hello"}`)
			}
			if w.Code != http.StatusOK || len(wire) != 1 {
				t.Fatalf("status=%d bound calls=%d body=%s", w.Code, len(wire), w.Body)
			}
			if got := <-wire; got != path+" Bearer "+key {
				t.Fatalf("wire=%s", got)
			}
			store := sch.GetChannelLogStore(scheduler.ChannelKindResponses)
			logs := store.Get(metrics.GenerateMetricsIdentityKey(bound.URL, key, service))
			wrong := store.Get(metrics.GenerateMetricsIdentityKey(primary.URL, key, service))
			if len(wrong) != 0 || len(logs) != 1 || logs[0].Model != "B" || logs[0].OriginalModel != "A" {
				t.Fatalf("bound logs=%+v default logs=%+v", logs, wrong)
			}
			stats := manager.GetKeyModelHistoricalStatsMultiURL([]string{bound.URL}, key, service, time.Minute, time.Minute)
			if len(stats["B"]) != 2 || stats["B"][1].RequestCount != 1 || stats["B"][1].SuccessCount != 1 {
				t.Fatalf("bound target metrics=%+v", stats)
			}
		})
	}
}

func TestCompactHandler_V2RoutingOutcomeUsesTransportModel(t *testing.T) {
	for _, denied := range []bool{false, true} {
		name := "sent"
		if denied {
			name = "not sent"
		}
		t.Run(name, func(t *testing.T) {
			calls := make(chan struct{}, 2)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls <- struct{}{}
				_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"role":"assistant","content":"summary"},"finish_reason":"stop"}]}`)
			}))
			defer server.Close()
			router, sch := newCompactTestRouter(t, []config.UpstreamConfig{
				{Name: "eligible", BaseURL: server.URL, ChannelUID: "compact-eligible", APIKeys: []string{"sk-target"}, ServiceType: "openai", Status: "active", SupportedModels: []string{"D"}, CompactModel: "D", ModelMapping: map[string]string{"D": "E"}},
				{Name: "unsupported", BaseURL: server.URL, ChannelUID: "compact-unsupported", APIKeys: []string{"sk-other"}, ServiceType: "openai", Status: "active", SupportedModels: []string{"Z"}},
			})
			sch.SetCandidateFilterProvider(func(_ context.Context, _ scheduler.ChannelKind, _ string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
				return func(rows []scheduler.ChannelInfo, _ func(scheduler.ChannelInfo) *config.UpstreamConfig, _ func(scheduler.ChannelInfo, *config.UpstreamConfig) bool) ([]scheduler.ChannelInfo, error) {
					return rows, nil
				}, func(string) string { return "compact-routing-outcome" }
			})
			var outcomes []autopilot.RoutingOutcome
			common.SetRoutingOutcomeRecorderHook(func(_ string, outcome autopilot.RoutingOutcome) { outcomes = append(outcomes, outcome) })
			t.Cleanup(func() { common.SetRoutingOutcomeRecorderHook(nil) })
			input := `{"type":"message","role":"user","content":"hello"},`
			wantStatus, wantCalls, wantModel := http.StatusOK, 1, "E"
			if denied {
				isolateCompactModel(t, sch.GetResponsesMetricsManager().ModelCircuit(), "compact-eligible", "sk-target", "E")
				wantStatus, wantCalls, wantModel = http.StatusServiceUnavailable, 0, ""
			}
			w := performResponsesHandlerRequest(t, router, `{"model":"A","input":[`+input+`{"type":"compaction_trigger"}]}`)
			if w.Code != wantStatus || len(calls) != wantCalls {
				t.Fatalf("status=%d calls=%d body=%s", w.Code, len(calls), w.Body)
			}
			if len(outcomes) != 1 || !outcomes[0].Terminal || outcomes[0].ActualModel != wantModel || outcomes[0].Success == denied {
				t.Fatalf("outcomes=%+v want actual model %q", outcomes, wantModel)
			}
		})
	}
}

func TestCompactHandler_ExhaustedNativePoolStillTriesLocalKeys(t *testing.T) {
	calls := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls <- r.URL.Path + " " + r.Header.Get("Authorization")
		if strings.HasSuffix(r.URL.Path, "/compact") {
			http.Error(w, "temporary upstream failure", http.StatusBadGateway)
			return
		}
		_, _ = io.WriteString(w, `{"id":"ok","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"summary"}]}]}`)
	}))
	defer server.Close()
	router, _ := newCompactTestRouter(t, []config.UpstreamConfig{{
		Name: "native-local", BaseURL: server.URL, ServiceType: "responses", Status: "active", CompactModel: "D",
		ModelMapping: map[string]string{"A": "B", "D": "E"}, APIKeys: []string{"sk-1", "sk-2", "sk-local"},
		APIKeyConfigs: []config.APIKeyConfig{{Key: "sk-1", AvailableModels: []string{"B"}}, {Key: "sk-2", AvailableModels: []string{"B"}}, {Key: "sk-local", AvailableModels: []string{"E"}}},
	}})
	w := performCompactRequest(t, router, `{"model":"A","input":"hello"}`)
	if w.Code != http.StatusOK || len(calls) != 3 {
		t.Fatalf("status=%d calls=%d body=%s", w.Code, len(calls), w.Body)
	}
	for _, want := range []string{"/v1/responses/compact Bearer sk-1", "/v1/responses/compact Bearer sk-2", "/v1/responses Bearer sk-local"} {
		if got := <-calls; got != want {
			t.Fatalf("got %q want %q", got, want)
		}
	}
}
