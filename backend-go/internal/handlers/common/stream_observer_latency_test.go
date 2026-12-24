package common

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/gin-gonic/gin"
)

func TestRecordLatencyObservationFromSuccessRequiresProfileAndEffectiveContent(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store := metrics.NewChannelLogStore()
	key := "route|key-hash"
	requestID := "attempt-latency"
	base := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	store.Record(key, &metrics.ChannelLog{RequestID: requestID, Status: metrics.StatusStreaming})
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	req := httptest.NewRequest("POST", "/v1/responses", nil)
	profile := autopilot.RequestProfile{Model: "model-a", TaskClass: autopilot.TaskClassWorker}
	c.Request = req.WithContext(autopilot.ContextWithRequestProfile(req.Context(), profile))
	StartStreamTimeoutObservation(c, store, key, requestID, base.Add(9*time.Second))
	SetStreamAttemptStartedAt(c, base)
	GetStreamTimeoutObserver(c).MarkFirstContent(base.Add(10 * time.Second))

	var gotIdentity autopilot.LatencyIdentity
	var gotObservation autopilot.LatencyObservation
	calls := 0
	SetLatencyObservationHook(func(identity autopilot.LatencyIdentity, _ autopilot.LatencyCohort, observation autopilot.LatencyObservation) {
		calls++
		gotIdentity = identity
		gotObservation = observation
	})
	t.Cleanup(func() { SetLatencyObservationHook(nil) })

	RecordLatencyObservationFromSuccess(c, "channel-a", "https://endpoint.invalid", "secret-key", "responses", "model-a", "medium")
	if calls != 1 {
		t.Fatalf("observation calls=%d, want 1", calls)
	}
	if gotIdentity.ChannelUID != "channel-a" || gotIdentity.Protocol != "responses" || gotIdentity.Model != "model-a" || gotIdentity.Effort != "medium" || gotIdentity.RequestClass != string(autopilot.TaskClassWorker) {
		t.Fatalf("identity=%+v", gotIdentity)
	}
	if gotIdentity.EndpointUID == "" || gotIdentity.KeyHash == "" || gotObservation.FirstContentMs < 9500 || gotObservation.FirstContentMs > 10500 {
		t.Fatalf("identity/observation=%+v/%+v", gotIdentity, gotObservation)
	}
}

func TestRecordLatencyObservationFromSuccessSkipsMissingProfileAndContent(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/responses", nil)
	calls := 0
	SetLatencyObservationHook(func(autopilot.LatencyIdentity, autopilot.LatencyCohort, autopilot.LatencyObservation) { calls++ })
	t.Cleanup(func() { SetLatencyObservationHook(nil) })

	RecordLatencyObservationFromSuccess(c, "channel-a", "https://endpoint.invalid", "secret-key", "responses", "model-a", "medium")
	if calls != 0 {
		t.Fatalf("missing profile must not produce observation, calls=%d", calls)
	}
}

func TestStreamObserverRecordsContentAndAttemptLatencySeparately(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store := metrics.NewChannelLogStore()
	key := "route|key-hash"
	requestID := "attempt-1"
	base := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	store.Record(key, &metrics.ChannelLog{RequestID: requestID, Status: metrics.StatusStreaming})
	c, _ := gin.CreateTestContext(httptest.NewRecorder())

	// Stream observer retains old HTTP-200-to-content start, while the new
	// attempt clock starts before SendRequestWithLifecycleTrace.
	StartStreamTimeoutObservation(c, store, key, requestID, base.Add(9*time.Second))
	SetStreamAttemptStartedAt(c, base)
	GetStreamTimeoutObserver(c).MarkFirstContent(base.Add(10 * time.Second))

	got := store.Get(key)[0]
	if got.FirstContentLatencyMs < 500 || got.FirstContentLatencyMs > 1500 {
		t.Fatalf("legacy firstContentLatencyMs=%d, want ~1s after response headers", got.FirstContentLatencyMs)
	}
	if got.AttemptFirstContentLatencyMs < 9500 || got.AttemptFirstContentLatencyMs > 10500 {
		t.Fatalf("attemptFirstContentLatencyMs=%d, want ~10s from actual outbound start", got.AttemptFirstContentLatencyMs)
	}
}
