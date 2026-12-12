package common

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/BenedictKing/ccx/internal/warmup"
	"github.com/gin-gonic/gin"
)

func TestTryUpstreamTransientFailureDoesNotOpenLegacyLongCircuit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":{"message":"temporary gateway failure","type":"server_error"}}`))
	}))
	defer server.Close()
	h := newCrossModelHarness(t, server.URL)
	defer h.cleanup()
	tracker := h.channelScheduler.GetMetricsManagerForRoute(h.executionRoute).ModelCircuit()
	keyHash := metrics.ModelCircuitKeyHash("sk-gpt")
	tracker.RecordModelFailure("ch_gpt_chat", keyHash, "gpt-5.6-openai", "old evidence")
	_, _, _, _ = h.run(t, []byte(`{"model":"gpt-5.6-sol","input":"ping","stream":false}`))
	if tracker.IsModelCircuitOpen("ch_gpt_chat", keyHash, "gpt-5.6-openai") {
		t.Fatal("legacy long circuit extended the fixed ten second transient isolation")
	}
}

func TestTryUpstreamStructuredModelRejectionDoesNotEnterTransientIsolation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"message":"model not found","code":"model_not_found"}}`))
	}))
	defer server.Close()
	h := newCrossModelHarness(t, server.URL)
	defer h.cleanup()
	body := []byte(`{"model":"gpt-5.6-sol","input":"ping","stream":false}`)
	_, _, _, _ = h.run(t, body)
	tracker := h.channelScheduler.GetMetricsManagerForRoute(h.executionRoute).ModelCircuit()
	if !tracker.IsAvailable("ch_gpt_chat", metrics.ModelCircuitKeyHash("sk-gpt"), "gpt-5.6-openai") {
		t.Fatal("structured model rejection incorrectly entered transient isolation")
	}
	if requests.Load() != 1 {
		t.Fatalf("expected one outbound rejection, got %d", requests.Load())
	}
}

func TestTryUpstreamStructured5xxRejectionDoesNotEnterTransientIsolation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"message":"invalid request parameters","code":"invalid_request"}}`))
	}))
	defer server.Close()
	h := newCrossModelHarness(t, server.URL)
	defer h.cleanup()
	_, _, _, _ = h.run(t, []byte(`{"model":"gpt-5.6-sol","input":"ping","stream":false}`))
	tracker := h.channelScheduler.GetMetricsManagerForRoute(h.executionRoute).ModelCircuit()
	if !tracker.IsAvailable("ch_gpt_chat", metrics.ModelCircuitKeyHash("sk-gpt"), "gpt-5.6-openai") {
		t.Fatal("structured invalid_request 5xx must not open transient circuit")
	}
}

func TestTryUpstreamInvalidResponseDoesNotOpenLegacyLongCircuit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	cfgManager, sched, mm, cleanup := newTestFailoverDependencies(t, config.UpstreamConfig{
		Name: "invalid-response", ChannelUID: "ch-invalid-response", BaseURL: server.URL,
		APIKeys: []string{"sk-invalid"}, Status: "active", ServiceType: "openai",
	})
	defer cleanup()
	tracker := sched.GetMetricsManagerForRoute(scheduler.ChannelRouteRef{Kind: string(scheduler.ChannelKindResponses), Index: 0, ChannelUID: "ch-invalid-response"}).ModelCircuit()
	keyHash := metrics.ModelCircuitKeyHash("sk-invalid")
	tracker.RecordModelFailure("ch-invalid-response", keyHash, "test", "old evidence")
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"test"}`))
	upstream := &cfgManager.GetConfig().Upstream[0]
	_, _, _, _, _, _ = TryUpstreamWithAllKeys(c, config.NewEnvConfig(), cfgManager, sched,
		scheduler.ChannelKindResponses, "Responses", mm, upstream,
		[]warmup.URLLatencyResult{{URL: server.URL, OriginalIdx: 0}}, []byte(`{"model":"test"}`), nil, false,
		func(u *config.UpstreamConfig, failed map[string]bool) (string, error) {
			return cfgManager.GetNextAPIKey(u, failed, "Responses")
		},
		func(c *gin.Context, u *config.UpstreamConfig, key string) (*http.Request, error) {
			return http.NewRequestWithContext(c.Request.Context(), http.MethodPost, u.BaseURL, nil)
		}, nil, nil, nil,
		func(c *gin.Context, resp *http.Response, u *config.UpstreamConfig, key string, body []byte) (*types.Usage, error) {
			defer resp.Body.Close()
			return nil, ErrInvalidResponseBody
		}, "test", "", 0, sched.GetChannelLogStore(scheduler.ChannelKindResponses))
	if tracker.IsModelCircuitOpen("ch-invalid-response", keyHash, "test") {
		t.Fatal("response processing error opened old sixty-second circuit")
	}
}

func TestTryUpstreamTransientRecoveryLimitsRealOutboundUntilTwoSuccesses(t *testing.T) {
	if testing.Short() {
		t.Skip("requires real ten-second isolation")
	}
	gin.SetMode(gin.TestMode)
	var requests atomic.Int32
	entered := make(chan struct{})
	resume := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		if n <= 3 {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`{"error":{"message":"temporary gateway failure","type":"server_error"}}`))
			return
		}
		if n == 4 {
			close(entered)
			<-resume
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	h := newCrossModelHarness(t, server.URL)
	defer h.cleanup()
	body := []byte(`{"model":"gpt-5.6-sol","input":"ping","stream":false}`)
	for i := int32(1); i <= 3; i++ {
		_, _, _, _ = h.run(t, body)
		if got := requests.Load(); got != i {
			t.Fatalf("failure %d: outbound=%d", i, got)
		}
	}
	time.Sleep(10100 * time.Millisecond)
	finished := make(chan struct{})
	go func() { defer close(finished); _, _, _, _ = h.run(t, body) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("real recovery request never reached upstream")
	}
	_, _, _, _ = h.run(t, body)
	if got := requests.Load(); got != 4 {
		t.Fatalf("in-flight recovery allowed another outbound: %d", got)
	}
	close(resume)
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("recovery request did not finish")
	}
	_, _, _, _ = h.run(t, body)
	if got := requests.Load(); got != 5 {
		t.Fatalf("second success attempt was blocked: %d", got)
	}
	tracker := h.channelScheduler.GetMetricsManagerForRoute(h.executionRoute).ModelCircuit()
	if !tracker.IsAvailable("ch_gpt_chat", metrics.ModelCircuitKeyHash("sk-gpt"), "gpt-5.6-openai") {
		t.Fatal("two real successes did not restore normal candidate availability")
	}
}

func TestTryUpstreamStructured5xxModelNotFoundDoesNotEnterTransientIsolation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"message":"Model gpt-5.6-openai does not exist","code":"model_not_found","type":"new_api_error"}}`))
	}))
	defer server.Close()
	h := newCrossModelHarness(t, server.URL)
	defer h.cleanup()
	_, _, _, _ = h.run(t, []byte(`{"model":"gpt-5.6-sol","input":"ping","stream":false}`))
	tracker := h.channelScheduler.GetMetricsManagerForRoute(h.executionRoute).ModelCircuit()
	if !tracker.IsAvailable("ch_gpt_chat", metrics.ModelCircuitKeyHash("sk-gpt"), "gpt-5.6-openai") {
		t.Fatal("structured model_not_found 5xx must not open transient circuit")
	}
}

func TestTryUpstreamTransientModelCircuitBlocksSubsequentOutboundAttempt(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":{"message":"temporary gateway failure","type":"server_error"}}`))
	}))
	defer server.Close()

	h := newCrossModelHarness(t, server.URL)
	defer h.cleanup()
	body := []byte(`{"model":"gpt-5.6-sol","input":"ping","stream":false}`)

	for i := int32(1); i <= 3; i++ {
		_, _, _, _ = h.run(t, body)
		if got := requests.Load(); got != i {
			t.Fatalf("failure %d: outbound=%d", i, got)
		}
	}
	_, _, _, _ = h.run(t, body)
	if got := requests.Load(); got != 3 {
		t.Fatalf("second request must be held during the 10s model isolation, outbound count = %d", got)
	}
}
