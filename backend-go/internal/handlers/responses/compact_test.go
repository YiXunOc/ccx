package responses

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/gin-gonic/gin"
)

func newCompactTestRouter(t *testing.T, upstreams []config.UpstreamConfig) (*gin.Engine, *scheduler.ChannelScheduler) {
	t.Helper()
	return newCompactTestRouterWithConfig(t, setupResponsesTestConfigManager(t, upstreams))
}

func newCompactTestRouterWithConfig(t *testing.T, cfgManager *config.ConfigManager) (*gin.Engine, *scheduler.ChannelScheduler) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	messagesMetrics := metrics.NewMetricsManager()
	responsesMetrics := metrics.NewMetricsManager()
	geminiMetrics := metrics.NewMetricsManager()
	chatMetrics := metrics.NewMetricsManager()
	imagesMetrics := metrics.NewMetricsManager()
	traceAffinity := session.NewTraceAffinityManager()

	t.Cleanup(func() {
		messagesMetrics.Stop()
		responsesMetrics.Stop()
		geminiMetrics.Stop()
		chatMetrics.Stop()
		imagesMetrics.Stop()
		traceAffinity.Stop()
	})

	sch := scheduler.NewChannelScheduler(
		cfgManager,
		messagesMetrics,
		responsesMetrics,
		geminiMetrics,
		chatMetrics,
		imagesMetrics,
		traceAffinity,
		nil,
	)

	envCfg := &config.EnvConfig{
		ProxyAccessKey:     "secret-key",
		MaxRequestBodySize: 1024 * 1024,
	}

	r := gin.New()
	r.POST("/v1/responses/compact", CompactHandler(envCfg, cfgManager, nil, sch))
	r.POST("/v1/responses", Handler(envCfg, cfgManager, nil, sch))
	return r, sch
}

func performCompactRequest(t *testing.T, router *gin.Engine, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", "secret-key")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w
}

func isolateCompactModel(t *testing.T, tracker *metrics.ModelCircuitTracker, channel, key, model string) {
	t.Helper()
	for _, id := range []string{"a", "b", "c"} {
		lease, ok := tracker.AcquireAttempt(channel, metrics.ModelCircuitKeyHash(key), model, id)
		if !ok {
			t.Fatalf("model isolated before %s", id)
		}
		tracker.RecordTransientFailure(lease, "upstream failure")
	}
}

func TestCompactHandler_ManualModelUsesWireTargetForKeyAndAccounting(t *testing.T) {
	for _, tc := range []struct {
		name, service, input, override, target, path string
		v2                                           bool
		keyTargetSource                              string
	}{
		{name: "native", service: "responses", input: "A", override: "D", target: "B", path: "/v1/responses/compact"},
		{name: "case-sensitive", service: "responses", input: "a", target: "a", path: "/v1/responses/compact"},
		{name: "local", service: "openai", input: "A", target: "B", path: "/v1/chat/completions"},
		{name: "local override", service: "openai", input: "A", override: "D", target: "E", path: "/v1/chat/completions"},
		{name: "local unmapped override", service: "openai", input: "A", override: "X", target: "X", path: "/v1/chat/completions"},
		{name: "local v2", service: "openai", input: "A", target: "B", path: "/v1/chat/completions", v2: true},
		{name: "local v2 override", service: "openai", input: "A", override: "D", target: "E", path: "/v1/chat/completions", v2: true},
		{name: "gemini URL", service: "gemini", input: "A", target: "B", path: "/v1beta/models/B:generateContent"},
		{name: "native key mapping", service: "responses", input: "A", target: "K", path: "/v1/responses/compact", keyTargetSource: "A"},
		{name: "local derived key mapping", service: "openai", input: "A", override: "D", target: "K", path: "/v1/chat/completions", keyTargetSource: "D"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type wireRequest struct{ path, key, model string }
			requests := make(chan wireRequest, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var payload struct {
					Model string `json:"model"`
				}
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Errorf("decode request: %v", err)
				}
				key := r.Header.Get("Authorization")
				if tc.service == "gemini" {
					key = "Bearer " + r.Header.Get("x-goog-api-key")
				}
				requests <- wireRequest{r.URL.Path, key, payload.Model}
				switch tc.service {
				case "responses":
					_, _ = io.WriteString(w, `{"id":"ok","output":[]}`)
				case "gemini":
					_, _ = io.WriteString(w, `{"candidates":[{"content":{"role":"model","parts":[{"text":"summary"}]},"finishReason":"STOP"}]}`)
				default:
					_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"role":"assistant","content":"summary"},"finish_reason":"stop"}]}`)
				}
			}))
			defer server.Close()
			var keyMapping map[string]string
			if tc.keyTargetSource != "" {
				keyMapping = map[string]string{tc.keyTargetSource: tc.target, tc.target: "wrong"}
			}
			router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{
				Name: "mapping", BaseURL: server.URL, ServiceType: tc.service, Status: "active",
				CompactModel: tc.override, ModelMapping: map[string]string{"A": "B", "B": "C", "D": "E", "E": "F"},
				APIKeys: []string{"sk-wrong", "sk-target"}, APIKeyConfigs: []config.APIKeyConfig{
					{Key: "sk-wrong", AvailableModels: []string{"wrong"}}, {Key: "sk-target", AvailableModels: []string{tc.target}, ModelMapping: keyMapping},
				},
			}})
			var w *httptest.ResponseRecorder
			if tc.v2 {
				w = performResponsesHandlerRequest(t, router, `{"model":"`+tc.input+`","input":[{"type":"message","role":"user","content":"hello"},{"type":"compaction_trigger"}]}`)
			} else {
				w = performCompactRequest(t, router, `{"model":"`+tc.input+`","input":"hello"}`)
			}
			if w.Code != http.StatusOK || len(requests) != 1 {
				t.Fatalf("status=%d outbound=%d body=%s", w.Code, len(requests), w.Body.String())
			}
			wireModel := tc.target
			if tc.service == "gemini" {
				wireModel = ""
			}
			if got := <-requests; got != (wireRequest{tc.path, "Bearer sk-target", wireModel}) {
				t.Fatalf("outbound=%+v; want path %s, target key and body model %q", got, tc.path, wireModel)
			}
			store := sch.GetChannelLogStore(scheduler.ChannelKindResponses)
			logs := store.Get(metrics.GenerateMetricsIdentityKey(server.URL, "sk-target", tc.service))
			if len(logs) != 1 || logs[0].Model != tc.target || logs[0].OriginalModel != tc.input || !logs[0].Success {
				t.Fatalf("logs=%+v; want wire model %s and original %s", logs, tc.target, tc.input)
			}
			history := sch.GetResponsesMetricsManager().GetKeyModelHistoricalStatsMultiURL([]string{server.URL}, "sk-target", tc.service, time.Minute, time.Minute)
			if len(history) != 1 || len(history[tc.target]) == 0 {
				t.Fatalf("history=%+v; want only target model %s", history, tc.target)
			}
		})
	}
}

func TestCompactHandler_FailoverUsesPhysicalRouteAndOriginalModel(t *testing.T) {
	for _, v2 := range []bool{false, true} {
		name := "compact"
		if v2 {
			name = "compact v2"
		}
		t.Run(name, func(t *testing.T) {
			seen := make(chan string, 4)
			upstream := func(service, model string, status int) *httptest.Server {
				t.Helper()
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var req struct {
						Model string `json:"model"`
					}
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Errorf("decode wire request: %v", err)
					}
					if req.Model != model || r.URL.Path != "/v1/chat/completions" {
						t.Errorf("%s wire path=%s model=%s, want chat and %s", service, r.URL.Path, req.Model, model)
					}
					seen <- service
					w.WriteHeader(status)
					if status == http.StatusOK {
						_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"role":"assistant","content":"summary"},"finish_reason":"stop"}]}`)
					} else {
						_, _ = io.WriteString(w, `{"error":"temporary unavailable"}`)
					}
				}))
				t.Cleanup(server.Close)
				return server
			}
			first := upstream("first", "B", http.StatusBadGateway)
			second := upstream("responses", "C", http.StatusOK)
			cfg := config.Config{
				ResponsesUpstream: []config.UpstreamConfig{
					{Name: "first", ChannelUID: "responses-first", Status: "active", Priority: 1, BaseURL: first.URL, ServiceType: "openai", CompactModel: "D", SupportedModels: []string{"D"}, APIKeys: []string{"sk-first"}, ModelMapping: map[string]string{"A": "wrong", "D": "B", "B": "wrong"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "sk-first", AvailableModels: []string{"B"}}}},
					{Name: "second", ChannelUID: "responses-second", Status: "active", Priority: 2, BaseURL: second.URL, ServiceType: "openai", CompactModel: "E", SupportedModels: []string{"E"}, APIKeys: []string{"sk-second"}, ModelMapping: map[string]string{"A": "wrong", "E": "C", "C": "wrong"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "sk-second", AvailableModels: []string{"C"}}}},
				},
			}
			data, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			cm, err := config.NewConfigManager(path, "")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cm.Close() })
			router, sch := newCompactTestRouterWithConfig(t, cm)
			var w *httptest.ResponseRecorder
			if v2 {
				w = performResponsesHandlerRequest(t, router, `{"model":"A","input":[{"type":"message","role":"user","content":"hello"},{"type":"compaction_trigger"}]}`)
			} else {
				w = performCompactRequest(t, router, `{"model":"A","input":"hello"}`)
			}
			if w.Code != http.StatusOK || len(seen) != 2 {
				t.Fatalf("status=%d outbound=%d body=%s", w.Code, len(seen), w.Body.String())
			}
			if a, b := <-seen, <-seen; a != "first" || b != "responses" {
				t.Fatalf("wire order %s, %s", a, b)
			}
			for i, want := range []struct {
				kind                scheduler.ChannelKind
				baseURL, key, model string
				status              int
			}{{scheduler.ChannelKindResponses, first.URL, "sk-first", "B", http.StatusBadGateway}, {scheduler.ChannelKindResponses, second.URL, "sk-second", "C", http.StatusOK}} {
				route := scheduler.ChannelRouteRef{Kind: string(want.kind), Index: i}
				logs := sch.GetChannelLogStoreForRoute(route).Get(metrics.GenerateMetricsIdentityKey(want.baseURL, want.key, "openai"))
				if len(logs) != 1 || logs[0].StatusCode != want.status || logs[0].Model != want.model || logs[0].OriginalModel != "A" || logs[0].InterfaceType != common.ChannelAPIType(want.kind) {
					t.Fatalf("wrong physical log for %+v: %+v", want, logs)
				}
				history := sch.GetMetricsManagerForRoute(route).GetKeyModelHistoricalStatsMultiURL([]string{want.baseURL}, want.key, "openai", time.Minute, time.Minute)
				if len(history) != 1 || len(history[want.model]) == 0 {
					t.Fatalf("wrong physical metrics for %+v: %+v", want, history)
				}
			}
		})
	}
}

func TestCompactHandler_SingleChannelRespectsModelRecoveryGate(t *testing.T) {
	var calls int
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"id":"ok","output":[]}`)
	}))
	defer upstream.Close()
	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "gate", BaseURL: upstream.URL, APIKeys: []string{"sk-test"}, ServiceType: "responses", Status: "active", ChannelUID: "compact-gate"}})
	tracker := sch.GetResponsesMetricsManager().ModelCircuit()
	isolateCompactModel(t, tracker, "compact-gate", "sk-test", "gpt-5")
	w := performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
	if w.Code != http.StatusServiceUnavailable || calls != 0 {
		t.Fatalf("status=%d outbound=%d; want 503 and zero outbound", w.Code, calls)
	}
}

func TestCompactHandler_SingleChannelKeyGateTriesNextKeyWithoutAccountingDenied(t *testing.T) {
	var calls []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Header.Get("Authorization"))
		_, _ = io.WriteString(w, `{"id":"resp_ok","status":"completed","output":[]}`)
	}))
	defer upstream.Close()
	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "key-gate", BaseURL: upstream.URL, APIKeys: []string{"sk-first", "sk-second"}, ServiceType: "responses", Status: "active", ChannelUID: "compact-key-gate"}})
	manager := sch.GetResponsesMetricsManager()
	for _, id := range []string{"a", "b", "c"} {
		lease, ok := manager.AcquireKeyRecoveryLease(upstream.URL, "sk-first", "responses", id, "")
		if !ok {
			t.Fatalf("key isolated before %s", id)
		}
		manager.SettleKeyRecoveryLease(lease, false, metrics.FailureClassTransient)
	}
	w := performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
	if w.Code != http.StatusOK || len(calls) != 1 || calls[0] != "Bearer sk-second" {
		t.Fatalf("status=%d calls=%v body=%s", w.Code, calls, w.Body.String())
	}
	key := metrics.GenerateMetricsIdentityKey(upstream.URL, "sk-first", "responses")
	if got := sch.GetChannelLogStore(scheduler.ChannelKindResponses).Get(key); len(got) != 0 {
		t.Fatalf("denied key logged outbound: %+v", got)
	}
}

func TestCompactHandler_NativeFailureRetriesRemainingNativeKeysBeforeLocalFallback(t *testing.T) {
	var calls []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		calls = append(calls, key)
		if key == "sk-k1" {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, `{"error":"temporary failure"}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"ok","output":[]}`)
	}))
	defer server.Close()
	up := config.UpstreamConfig{
		Name: "native-retry", BaseURL: server.URL, APIKeys: []string{"sk-k1", "sk-k2"},
		ServiceType: "responses", Status: "active", CompactModel: "E",
		ModelMapping: map[string]string{"A": "B", "E": "F"},
		APIKeyConfigs: []config.APIKeyConfig{
			{Key: "sk-k1", AvailableModels: []string{"B"}},
			{Key: "sk-k2", AvailableModels: []string{"B"}},
		},
	}
	router, _ := newCompactTestRouter(t, []config.UpstreamConfig{up})
	w := performCompactRequest(t, router, `{"model":"A","input":"hello"}`)
	if w.Code != http.StatusOK || len(calls) != 2 || calls[0] != "sk-k1" || calls[1] != "sk-k2" {
		t.Fatalf("status=%d calls=%v body=%s; want K1 failure then K2 native success", w.Code, calls, w.Body.String())
	}
}

func TestCompactHandler_NativeFailureThenLocalFallbackAccountsBothAttempts(t *testing.T) {
	for _, separateKeys := range []bool{false, true} {
		name := "same key"
		if separateKeys {
			name = "target-only fallback key"
		}
		t.Run(name, func(t *testing.T) {
			requests := make(chan string, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					Model string `json:"model"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode: %v", err)
				}
				requests <- r.URL.Path + " " + r.Header.Get("Authorization") + " " + body.Model
				if strings.HasSuffix(r.URL.Path, "/responses/compact") {
					w.WriteHeader(http.StatusNotFound)
					_, _ = io.WriteString(w, `{"error":"unsupported endpoint"}`)
					return
				}
				_, _ = io.WriteString(w, `{"id":"ok","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"summary"}]}]}`)
			}))
			defer server.Close()
			up := config.UpstreamConfig{Name: "fallback", BaseURL: server.URL, APIKeys: []string{"sk-native"}, ServiceType: "responses", Status: "active", ChannelUID: "compact-fallback", CompactModel: "D", ModelMapping: map[string]string{"A": "B", "B": "C", "D": "E", "E": "F"}}
			localKey := "sk-native"
			if separateKeys {
				localKey = "sk-local"
				up.APIKeys = []string{localKey, "sk-native"} // native must retain priority even if this key sorts first
				up.APIKeyConfigs = []config.APIKeyConfig{{Key: "sk-native", AvailableModels: []string{"B"}}, {Key: localKey, AvailableModels: []string{"E"}}}
			}
			router, sch := newCompactTestRouter(t, []config.UpstreamConfig{up})
			w := performCompactRequest(t, router, `{"model":"A","input":"hello"}`)
			if w.Code != http.StatusOK || len(requests) != 2 {
				t.Fatalf("status=%d outbound=%d body=%s", w.Code, len(requests), w.Body.String())
			}
			if got := <-requests; got != "/v1/responses/compact Bearer sk-native B" {
				t.Fatalf("native wire = %q", got)
			}
			if got := <-requests; got != "/v1/responses Bearer "+localKey+" E" {
				t.Fatalf("local wire = %q", got)
			}
			got := sch.GetResponsesMetricsManager().ToResponseMultiURL(0, []string{server.URL}, up.APIKeys, "responses", 0)
			if got.RequestCount != 2 || got.FailureCount != 1 || got.SuccessCount != 1 {
				t.Fatalf("metrics=%+v; want native failure and local success", got)
			}
			store := sch.GetChannelLogStore(scheduler.ChannelKindResponses)
			for _, want := range []struct {
				key, model string
				status     int
			}{{"sk-native", "B", http.StatusNotFound}, {localKey, "E", http.StatusOK}} {
				var found bool
				for _, log := range store.Get(metrics.GenerateMetricsIdentityKey(server.URL, want.key, "responses")) {
					if log.StatusCode == want.status && log.Model == want.model && log.OriginalModel == "A" {
						found = true
					}
				}
				if !found {
					t.Errorf("missing log: %+v, original A", want)
				}
			}
		})
	}
}

func TestCompactHandler_NativeTransientFailureRetriesLocalWithoutDoubleCounting(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, `{"error":"upstream unavailable"}`)
	}))
	defer upstream.Close()
	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "transient", BaseURL: upstream.URL, APIKeys: []string{"sk-transient"}, ServiceType: "responses", Status: "active", ChannelUID: "compact-transient"}})
	w := performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
	if w.Code != http.StatusServiceUnavailable || calls != 2 {
		t.Fatalf("status=%d outbound=%d; want native attempt and local fallback", w.Code, calls)
	}
	got := sch.GetResponsesMetricsManager().ToResponseMultiURL(0, []string{upstream.URL}, []string{"sk-transient"}, "responses", 0)
	if got.RequestCount != 2 || got.FailureCount != 2 {
		t.Fatalf("metrics=%+v; want two actual failed attempts", got)
	}
	tracker := sch.GetResponsesMetricsManager().ModelCircuit()
	if !tracker.IsAvailable("compact-transient", metrics.ModelCircuitKeyHash("sk-transient"), "gpt-5") {
		t.Fatal("same-request native and local failures counted as two independent requests")
	}
}

func TestCompactHandler_V2UsesExecutionRouteMetricsGate(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	up := config.UpstreamConfig{Name: "v2-route", BaseURL: upstream.URL, APIKeys: []string{"sk-route"}, ServiceType: "openai", Status: "active", ChannelUID: "compact-v2-route"}
	_, sch := newCompactTestRouter(t, []config.UpstreamConfig{up})
	cm := setupResponsesTestConfigManager(t, []config.UpstreamConfig{up})
	route := scheduler.ChannelRouteRef{Kind: string(scheduler.ChannelKindChat), Index: 0, ChannelUID: up.ChannelUID}
	routeManager := sch.GetMetricsManagerForRoute(route)
	isolateCompactModel(t, routeManager.ModelCircuit(), up.ChannelUID, "sk-route", "gpt-5")
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	_, _, _ = tryLocalCompactV2WithAllKeys(c, &up, 0, "gpt-5", cm, sch, sch.GetChannelLogStore(scheduler.ChannelKindResponses), []byte(`{"model":"gpt-5","input":[{"type":"message","role":"user","content":"hello"},{"type":"compaction_trigger"}]}`), &config.EnvConfig{}, nil, route)
	if calls != 0 {
		t.Fatalf("outbound=%d; route-specific recovery gate bypassed", calls)
	}
}

func TestCompactHandler_V2LocalRecoveryGateSkipsOutbound(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; w.WriteHeader(http.StatusOK) }))
	defer upstream.Close()
	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "v2-gate", BaseURL: upstream.URL, APIKeys: []string{"sk-v2"}, ServiceType: "openai", Status: "active", ChannelUID: "compact-v2-gate"}})
	tracker := sch.GetResponsesMetricsManager().ModelCircuit()
	isolateCompactModel(t, tracker, "compact-v2-gate", "sk-v2", "gpt-5")
	cm := setupResponsesTestConfigManager(t, []config.UpstreamConfig{{Name: "v2-gate", BaseURL: upstream.URL, APIKeys: []string{"sk-v2"}, ServiceType: "openai", Status: "active", ChannelUID: "compact-v2-gate"}})
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	up := &config.UpstreamConfig{Name: "v2-gate", BaseURL: upstream.URL, APIKeys: []string{"sk-v2"}, ServiceType: "openai", Status: "active", ChannelUID: "compact-v2-gate"}
	_, _, _ = tryLocalCompactV2WithAllKeys(c, up, 0, "gpt-5", cm, sch, sch.GetChannelLogStore(scheduler.ChannelKindResponses), []byte(`{"model":"gpt-5","input":[{"type":"message","role":"user","content":"hello"},{"type":"compaction_trigger"}]}`), &config.EnvConfig{}, nil)
	_ = router
	if calls != 0 {
		t.Fatalf("v2 outbound=%d; want zero", calls)
	}
}

func TestCompactHandler_StructuredModelErrorDoesNotTriggerTransientIsolation(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":{"code":"model_not_found","message":"model not found"}}`)
	}))
	defer upstream.Close()
	router, _ := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "model-error", BaseURL: upstream.URL, APIKeys: []string{"sk-model"}, ServiceType: "responses", Status: "active", ChannelUID: "compact-model-error"}})
	performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
	if calls != 2 {
		t.Fatalf("outbound=%d; want native and local (model error must not isolate)", calls)
	}
}

func TestCompactHandler_RetryAfterDoesNotIsolateModel(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":"overloaded"}`)
	}))
	defer upstream.Close()
	router, _ := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "rate", BaseURL: upstream.URL, APIKeys: []string{"sk-rate"}, ServiceType: "responses", Status: "active", ChannelUID: "compact-rate"}})
	performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
	performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
	if calls != 4 {
		t.Fatalf("outbound=%d; want 4 native/local attempts, no transient isolation", calls)
	}
}

func TestCompactHandler_TruncatedNativeSuccessIsNotCountedAsSuccess(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/responses/compact") {
			hijacker := w.(http.Hijacker)
			conn, _, err := hijacker.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 1000\r\nContent-Type: application/json\r\n\r\n{}")
			_ = conn.Close()
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":"invalid local request"}`)
	}))
	defer upstream.Close()
	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "truncated", BaseURL: upstream.URL, APIKeys: []string{"sk-truncated"}, ServiceType: "responses", Status: "active", ChannelUID: "compact-truncated"}})
	w := performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
	if w.Code == http.StatusOK {
		t.Fatalf("truncated success delivered: %s", w.Body.String())
	}
	got := sch.GetResponsesMetricsManager().ToResponseMultiURL(0, []string{upstream.URL}, []string{"sk-truncated"}, "responses", 0)
	if got.SuccessCount != 0 {
		t.Fatalf("truncated native response recorded success: %+v", got)
	}
}

func TestCompactHandler_EmptyLocalStreamDoesNotCountRecoverySuccess(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "empty-stream", BaseURL: upstream.URL, APIKeys: []string{"sk-empty"}, ServiceType: "openai", Status: "active", ChannelUID: "compact-empty-stream"}})
	w := performCompactRequest(t, router, `{"model":"gpt-5","input":"hello","stream":true}`)
	got := sch.GetResponsesMetricsManager().ToResponseMultiURL(0, []string{upstream.URL}, []string{"sk-empty"}, "openai", 0)
	if got.SuccessCount != 0 || w.Code == http.StatusOK {
		t.Fatalf("status=%d metrics=%+v; empty upstream stream is not a success", w.Code, got)
	}
}

type compactBrokenWriter struct{ *httptest.ResponseRecorder }

func (w *compactBrokenWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestCompactLocalStreamWriteFailureIsNotSuccess(t *testing.T) {
	c, _ := gin.CreateTestContext(&compactBrokenWriter{httptest.NewRecorder()})
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", nil)
	resp := &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("data: {\"type\":\"response.output_text.delta\",\"delta\":\"summary\"}\n\n"))}
	success, compactErr := handleLocalCompactStream(c, resp, "responses", structCompactRequest(), nil)
	if success || compactErr == nil || !compactErr.notSent {
		t.Fatalf("write failure success=%v error=%+v; want cancelled attempt", success, compactErr)
	}
}

func structCompactRequest() types.ResponsesRequest { return types.ResponsesRequest{Model: "gpt-5"} }

func TestCompactHandler_LocalNonFailoverErrorCountsOutbound(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":"invalid request"}`)
	}))
	defer upstream.Close()
	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "local-400", BaseURL: upstream.URL, APIKeys: []string{"sk-local"}, ServiceType: "openai", Status: "active"}})
	performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
	got := sch.GetResponsesMetricsManager().ToResponseMultiURL(0, []string{upstream.URL}, []string{"sk-local"}, "openai", 0)
	if calls != 1 || got.RequestCount != 1 || got.FailureCount != 1 {
		t.Fatalf("calls=%d metrics=%+v; want one failed outbound", calls, got)
	}
}

func TestCompactHandler_SingleChannelFailureRecordsMetricsAndLogs(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"unauthorized"}`)
	}))
	defer upstream.Close()

	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{
		Name:        "single-fail",
		BaseURL:     upstream.URL,
		APIKeys:     []string{"sk-test"},
		ServiceType: "responses",
		Status:      "active",
	}})

	// 统一分类策略下，Key/渠道全部失败后返回通用 503（不再透传最后一个上游错误的具体状态码），
	// 但渠道日志仍应精确记录每次尝试的真实结果（见下方 logs 断言）。
	w := performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d, body=%s", w.Code, http.StatusServiceUnavailable, w.Body.String())
	}

	metricsKey := metrics.GenerateMetricsIdentityKey(upstream.URL, "sk-test", "responses")
	logs := sch.GetChannelLogStore(scheduler.ChannelKindResponses).Get(metricsKey)
	if len(logs) != 2 {
		t.Fatalf("logs count = %d, want 2 (native and local)", len(logs))
	}
	if logs[0].Success {
		t.Fatalf("log success = true, want false")
	}
	if logs[0].StatusCode != http.StatusUnauthorized {
		t.Fatalf("log status = %d, want %d", logs[0].StatusCode, http.StatusUnauthorized)
	}
	if logs[0].Model != "gpt-5" {
		t.Fatalf("log model = %q, want gpt-5", logs[0].Model)
	}
	if logs[0].InterfaceType != "Responses" {
		t.Fatalf("log interfaceType = %q, want Responses", logs[0].InterfaceType)
	}
	if !strings.Contains(logs[0].ErrorInfo, "unauthorized") {
		t.Fatalf("log errorInfo = %q, want contains unauthorized", logs[0].ErrorInfo)
	}

	metricsResp := sch.GetResponsesMetricsManager().ToResponseMultiURL(0, []string{upstream.URL}, []string{"sk-test"}, "responses", 0)
	if metricsResp.RequestCount != 2 {
		t.Fatalf("requestCount = %d, want 2", metricsResp.RequestCount)
	}
	if metricsResp.FailureCount != 2 {
		t.Fatalf("failureCount = %d, want 2", metricsResp.FailureCount)
	}
	if metricsResp.SuccessCount != 0 {
		t.Fatalf("successCount = %d, want 0", metricsResp.SuccessCount)
	}
}

func TestCompactHandler_MultiChannelRespectsSupportedModels(t *testing.T) {
	skippedUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"id":"resp_skipped","status":"completed","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}`)
	}))
	defer skippedUpstream.Close()

	selectedUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"id":"resp_selected","status":"completed","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}`)
	}))
	defer selectedUpstream.Close()

	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{
		{
			Name:            "skip-image-models",
			BaseURL:         skippedUpstream.URL,
			APIKeys:         []string{"sk-skip"},
			ServiceType:     "responses",
			Status:          "active",
			SupportedModels: []string{"gpt-4*", "!*image*"},
		},
		{
			Name:            "allow-image-models",
			BaseURL:         selectedUpstream.URL,
			APIKeys:         []string{"sk-allow"},
			ServiceType:     "responses",
			Status:          "active",
			SupportedModels: []string{"gpt-4*"},
		},
	})

	w := performCompactRequest(t, router, `{"model":"gpt-4-image-preview","input":"hello"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", w.Code, http.StatusOK, w.Body.String())
	}

	metricsSkippedKey := metrics.GenerateMetricsIdentityKey(skippedUpstream.URL, "sk-skip", "responses")
	skippedLogs := sch.GetChannelLogStore(scheduler.ChannelKindResponses).Get(metricsSkippedKey)
	if len(skippedLogs) != 0 {
		t.Fatalf("skipped channel logs count = %d, want 0", len(skippedLogs))
	}

	metricsSelectedKey := metrics.GenerateMetricsIdentityKey(selectedUpstream.URL, "sk-allow", "responses")
	selectedLogs := sch.GetChannelLogStore(scheduler.ChannelKindResponses).Get(metricsSelectedKey)
	if len(selectedLogs) != 1 {
		t.Fatalf("selected channel logs count = %d, want 1", len(selectedLogs))
	}
	if !selectedLogs[0].Success {
		t.Fatal("selected channel success = false, want true")
	}
	if selectedLogs[0].Model != "gpt-4-image-preview" {
		t.Fatalf("selected channel model = %q, want gpt-4-image-preview", selectedLogs[0].Model)
	}
}

// TestCompactHandler_NoChannelSupportsModelReturnsGenericUnavailable 验证无渠道支持目标模型时
// （SelectChannel 直接报错、连一次上游尝试都没有发生）仍统一走通用 503，
// 不透传调度器内部的选型错误细节。
func TestCompactHandler_NoChannelSupportsModelReturnsGenericUnavailable(t *testing.T) {
	router, _ := newCompactTestRouter(t, []config.UpstreamConfig{
		{
			Name:            "exclude-image-a",
			BaseURL:         "https://example.com/v1",
			APIKeys:         []string{"sk-test-a"},
			ServiceType:     "responses",
			Status:          "active",
			SupportedModels: []string{"gpt-4*", "!*image*"},
		},
		{
			Name:            "exclude-image-b",
			BaseURL:         "https://example.net/v1",
			APIKeys:         []string{"sk-test-b"},
			ServiceType:     "responses",
			Status:          "active",
			SupportedModels: []string{"gpt-4*", "!*image*"},
		},
	})

	w := performCompactRequest(t, router, `{"model":"gpt-4-image-preview","input":"hello"}`)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d, body=%s", w.Code, http.StatusServiceUnavailable, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "currently unavailable") {
		t.Fatalf("body = %s, want generic service_unavailable message", w.Body.String())
	}
}

func TestCompactHandler_MultiChannelFailoverRecordsFailedChannelLogs(t *testing.T) {
	failedUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"unauthorized"}`)
	}))
	defer failedUpstream.Close()

	successUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"id":"resp_compact_ok","status":"completed","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}`)
	}))
	defer successUpstream.Close()

	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{
		{
			Name:        "fail-first",
			BaseURL:     failedUpstream.URL,
			APIKeys:     []string{"sk-fail"},
			ServiceType: "responses",
			Status:      "active",
		},
		{
			Name:        "succeed-second",
			BaseURL:     successUpstream.URL,
			APIKeys:     []string{"sk-ok"},
			ServiceType: "responses",
			Status:      "active",
		},
	})

	w := performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", w.Code, http.StatusOK, w.Body.String())
	}

	failedMetricsKey := metrics.GenerateMetricsIdentityKey(failedUpstream.URL, "sk-fail", "responses")
	failedLogs := sch.GetChannelLogStore(scheduler.ChannelKindResponses).Get(failedMetricsKey)
	if len(failedLogs) != 2 {
		t.Fatalf("failed channel logs count = %d, want 2", len(failedLogs))
	}
	if failedLogs[0].Success {
		t.Fatalf("failed channel log success = true, want false")
	}
	if failedLogs[0].StatusCode != http.StatusUnauthorized {
		t.Fatalf("failed channel status = %d, want %d", failedLogs[0].StatusCode, http.StatusUnauthorized)
	}

	successMetricsKey := metrics.GenerateMetricsIdentityKey(successUpstream.URL, "sk-ok", "responses")
	successLogs := sch.GetChannelLogStore(scheduler.ChannelKindResponses).Get(successMetricsKey)
	if len(successLogs) != 1 {
		t.Fatalf("success channel logs count = %d, want 1", len(successLogs))
	}
	if !successLogs[0].Success {
		t.Fatalf("success channel log success = false, want true")
	}
	if successLogs[0].StatusCode != http.StatusOK {
		t.Fatalf("success channel status = %d, want %d", successLogs[0].StatusCode, http.StatusOK)
	}
	if failedLogs[1].IsRetry || !failedLogs[0].IsRetry || !successLogs[0].IsRetry {
		t.Error("only the first compact attempt should be unmarked; local and cross-channel fallback should be retries")
	}

	failedMetrics := sch.GetResponsesMetricsManager().ToResponseMultiURL(0, []string{failedUpstream.URL}, []string{"sk-fail"}, "responses", 0)
	if failedMetrics.RequestCount != 2 || failedMetrics.FailureCount != 2 {
		t.Fatalf("failed channel metrics = %+v, want requestCount=2 failureCount=2", failedMetrics)
	}

	successMetrics := sch.GetResponsesMetricsManager().ToResponseMultiURL(1, []string{successUpstream.URL}, []string{"sk-ok"}, "responses", 0)
	if successMetrics.RequestCount != 1 || successMetrics.SuccessCount != 1 {
		t.Fatalf("success channel metrics = %+v, want requestCount=1 successCount=1", successMetrics)
	}
}

func TestCompactAttemptVisibleBeforeUpstreamResponds(t *testing.T) {
	for _, v2 := range []bool{false, true} {
		name := "native"
		if v2 {
			name = "v2"
		}
		t.Run(name, func(t *testing.T) {
			const key = "fixture-compact-live"
			var store *metrics.ChannelLogStore
			var metricsKey string
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rows := store.Get(metricsKey)
				if len(rows) != 1 || rows[0].AttemptSeq != 1 || rows[0].RequestCorrelationID == "" || rows[0].RequestTerminal || rows[0].CompletedAt != nil {
					t.Errorf("outbound log is not visible before reply: %+v", rows)
				}
				w.Header().Set("Content-Type", "application/json")
				if v2 {
					_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"role":"assistant","content":"summary"},"finish_reason":"stop"}]}`)
					return
				}
				_, _ = io.WriteString(w, `{"id":"resp_compact","status":"completed","output":[]}`)
			}))
			defer upstream.Close()
			service := "responses"
			if v2 {
				service = "openai"
			}
			router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "live", BaseURL: upstream.URL, APIKeys: []string{key}, ServiceType: service, Status: "active"}})
			store = sch.GetChannelLogStore(scheduler.ChannelKindResponses)
			metricsKey = metrics.GenerateMetricsIdentityKey(upstream.URL, key, service)
			var w *httptest.ResponseRecorder
			if v2 {
				w = performResponsesHandlerRequest(t, router, `{"model":"gpt-5","input":[{"type":"message","role":"user","content":"hello"},{"type":"compaction_trigger"}]}`)
			} else {
				w = performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
			}
			rows := store.Get(metricsKey)
			if w.Code != http.StatusOK || len(rows) != 1 || rows[0].Status != metrics.StatusCompleted || !rows[0].RequestTerminal || rows[0].ExpectedAttemptCount != 1 {
				t.Fatalf("response %d; terminal log: %+v", w.Code, rows)
			}
		})
	}
}
