package responses

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/gin-gonic/gin"
)

func newCompactTestRouter(t *testing.T, upstreams []config.UpstreamConfig) (*gin.Engine, *scheduler.ChannelScheduler) {
	t.Helper()
	gin.SetMode(gin.TestMode)

	cfgManager := setupResponsesTestConfigManager(t, upstreams)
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

func TestCompactHandler_NativeFailureThenLocalFallbackAccountsBothAttempts(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if strings.HasSuffix(r.URL.Path, "/responses/compact") {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":"unsupported endpoint"}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"resp_ok","object":"response","status":"completed","model":"gpt-5","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"summary"}]}]}`)
	}))
	defer upstream.Close()
	router, sch := newCompactTestRouter(t, []config.UpstreamConfig{{Name: "fallback", BaseURL: upstream.URL, APIKeys: []string{"sk-test"}, ServiceType: "responses", Status: "active", ChannelUID: "compact-fallback"}})
	w := performCompactRequest(t, router, `{"model":"gpt-5","input":"hello"}`)
	if w.Code != http.StatusOK || calls != 2 {
		t.Fatalf("status=%d outbound=%d body=%s", w.Code, calls, w.Body.String())
	}
	got := sch.GetResponsesMetricsManager().ToResponseMultiURL(0, []string{upstream.URL}, []string{"sk-test"}, "responses", 0)
	if got.RequestCount != 2 || got.FailureCount != 1 || got.SuccessCount != 1 {
		t.Fatalf("metrics=%+v; want native failure and local success", got)
	}
	logs := sch.GetChannelLogStore(scheduler.ChannelKindResponses).Get(metrics.GenerateMetricsIdentityKey(upstream.URL, "sk-test", "responses"))
	if len(logs) != 2 || logs[1].StatusCode != http.StatusNotFound || logs[1].Success || !logs[0].Success {
		t.Fatalf("logs: newest=%+v older=%+v", logs[0], logs[1])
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
	routeManager := metrics.NewMetricsManager()
	defer routeManager.Stop()
	isolateCompactModel(t, routeManager.ModelCircuit(), up.ChannelUID, "sk-route", "gpt-5")
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	_, _, _ = tryLocalCompactV2WithAllKeys(c, &up, 0, "gpt-5", cm, sch, sch.GetChannelLogStore(scheduler.ChannelKindResponses), []byte(`{"model":"gpt-5","input":[{"type":"message","role":"user","content":"hello"},{"type":"compaction_trigger"}]}`), &config.EnvConfig{}, nil, routeManager)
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

	failedMetrics := sch.GetResponsesMetricsManager().ToResponseMultiURL(0, []string{failedUpstream.URL}, []string{"sk-fail"}, "responses", 0)
	if failedMetrics.RequestCount != 2 || failedMetrics.FailureCount != 2 {
		t.Fatalf("failed channel metrics = %+v, want requestCount=2 failureCount=2", failedMetrics)
	}

	successMetrics := sch.GetResponsesMetricsManager().ToResponseMultiURL(1, []string{successUpstream.URL}, []string{"sk-ok"}, "responses", 0)
	if successMetrics.RequestCount != 1 || successMetrics.SuccessCount != 1 {
		t.Fatalf("success channel metrics = %+v, want requestCount=1 successCount=1", successMetrics)
	}
}
