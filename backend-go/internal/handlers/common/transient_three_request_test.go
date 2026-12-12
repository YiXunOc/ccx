package common

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/gin-gonic/gin"
)

func TestThreeIndependentTransientFailuresBeforeShortIsolation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"message":"模型 gpt-6.1-sol 的渠道均不可用（codex·熔断冷却）","type":"api_error","param":"","code":"no_available_channel"}}`))
	}))
	defer server.Close()
	h := newCrossModelHarness(t, server.URL)
	defer h.cleanup()
	body := []byte(`{"model":"gpt-6.1-sol","input":"ping","stream":false}`)
	mm := h.channelScheduler.GetMetricsManagerForRoute(h.executionRoute)
	for n := int32(1); n <= 3; n++ {
		_, _, _, _ = h.run(t, body, WithExecutionModel("gpt-6.1-sol"))
		if got := calls.Load(); got != n {
			t.Fatalf("failure %d: outbound=%d; want %d", n, got, n)
		}
		wantOpen := n == 3
		if got := mm.GetKeyCircuitState(server.URL, "sk-gpt", "openai") == metrics.CircuitStateOpen; got {
			t.Fatalf("failure %d: model-specific failure opened entire key", n)
		}
		if got := !mm.ModelCircuit().IsAvailable("ch_gpt_chat", metrics.ModelCircuitKeyHash("sk-gpt"), "gpt-6.1-sol"); got != wantOpen {
			t.Fatalf("failure %d: model open=%t; want %t", n, got, wantOpen)
		}
	}
	_, _, _, _ = h.run(t, body, WithExecutionModel("gpt-6.1-sol"))
	if got := calls.Load(); got != 3 {
		t.Fatalf("cooldown sent another request: %d", got)
	}
}
