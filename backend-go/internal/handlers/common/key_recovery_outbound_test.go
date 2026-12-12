package common

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/gin-gonic/gin"
)

// This exercises the Key gate without a model failure: it must block its own outbound requests.
func TestOrdinaryOutboundKeyIsolationIndependentOfModelGate(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	h := newCrossModelHarness(t, server.URL)
	defer h.cleanup()
	mm := h.channelScheduler.GetMetricsManagerForRoute(h.executionRoute)
	for _, id := range []string{"failure-1", "failure-2", "failure-3"} {
		lease, admitted := mm.AcquireKeyRecoveryLease(server.URL, "sk-gpt", "openai", id, "")
		if !admitted {
			t.Fatalf("key isolated before %s", id)
		}
		mm.SettleKeyRecoveryLease(lease, false, metrics.FailureClassTransient)
	}
	_, _, _, _ = h.run(t, []byte(`{"model":"gpt-5.6-sol","input":"ping","stream":false}`))
	if got := calls.Load(); got != 0 {
		t.Fatalf("isolated key reached upstream despite available model: %d", got)
	}
}

func TestOrdinaryOutboundRetryAfterServerErrorDoesNotIsolateKey(t *testing.T) {
	gin.SetMode(gin.TestMode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"message":"retry later","type":"server_error"}}`))
	}))
	defer server.Close()
	h := newCrossModelHarness(t, server.URL)
	defer h.cleanup()
	_, _, _, _ = h.run(t, []byte(`{"model":"gpt-5.6-sol","input":"ping","stream":false}`))
	mm := h.channelScheduler.GetMetricsManagerForRoute(h.executionRoute)
	if got := mm.GetKeyCircuitState(server.URL, "sk-gpt", "openai"); got != metrics.CircuitStateClosed {
		t.Fatalf("Retry-After is not a fixed transient fault; key=%v", got)
	}
}

func TestOrdinaryOutboundStructuredServerRejectionDoesNotIsolateKey(t *testing.T) {
	gin.SetMode(gin.TestMode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"message":"Model unavailable","code":"model_not_found","type":"new_api_error"}}`))
	}))
	defer server.Close()
	h := newCrossModelHarness(t, server.URL)
	defer h.cleanup()
	_, _, _, _ = h.run(t, []byte(`{"model":"gpt-5.6-sol","input":"ping","stream":false}`))
	mm := h.channelScheduler.GetMetricsManagerForRoute(h.executionRoute)
	if got := mm.GetKeyCircuitState(server.URL, "sk-gpt", "openai"); got != metrics.CircuitStateClosed {
		t.Fatalf("structured model rejection must not isolate key: %v", got)
	}
}

func TestOrdinaryOutboundKeyRecoveryLeaseRealRequests(t *testing.T) {
	if testing.Short() {
		t.Skip("requires real ten-second isolation")
	}
	gin.SetMode(gin.TestMode)
	var calls atomic.Int32
	entered, resume := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 1 {
			close(entered)
			<-resume
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	h := newCrossModelHarness(t, server.URL)
	defer h.cleanup()
	body := []byte(`{"model":"gpt-5.6-sol","input":"ping","stream":false}`)
	mm := h.channelScheduler.GetMetricsManagerForRoute(h.executionRoute)
	key, svc := "sk-gpt", "openai"
	for i := 1; i <= 3; i++ {
		lease, ok := mm.AcquireKeyRecoveryLease(server.URL, key, svc, fmt.Sprintf("setup-%d", i), fmt.Sprintf("model-%d", i))
		if !ok {
			t.Fatal("key isolated before three independent failures")
		}
		mm.SettleKeyRecoveryLease(lease, false, metrics.FailureClassTransient)
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("fixture unexpectedly sent %d upstream calls", got)
	}
	if state := mm.GetKeyCircuitState(server.URL, key, svc); state != metrics.CircuitStateOpen {
		t.Fatalf("transient failure should isolate key, state=%v", state)
	}
	time.Sleep(10100 * time.Millisecond)
	done := make(chan struct{})
	go func() { defer close(done); _, _, _, _ = h.run(t, body) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("recovery request never reached upstream")
	}
	blocked := make(chan struct{})
	go func() { defer close(blocked); _, _, _, _ = h.run(t, body) }()
	select {
	case <-blocked:
	case <-time.After(2 * time.Second):
		t.Fatal("competing request waited for pending recovery")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("pending key allowed second outbound: %d", got)
	}
	close(resume)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("recovery request did not finish")
	}
	// A canceled/ignored trial releases its slot without erasing the first success.
	ignored, allowed := mm.AcquireKeyRecoveryLease(server.URL, key, svc)
	if !allowed {
		t.Fatal("key did not admit a pending trial after first success")
	}
	mm.SettleKeyRecoveryLease(ignored, false, metrics.FailureClassNone)
	_, _, _, _ = h.run(t, body)
	if got := calls.Load(); got != 2 {
		t.Fatalf("second qualifying success blocked: %d", got)
	}
	if state := mm.GetKeyCircuitState(server.URL, key, svc); state != metrics.CircuitStateClosed {
		t.Fatalf("two successes did not restore key: %v", state)
	}
}
