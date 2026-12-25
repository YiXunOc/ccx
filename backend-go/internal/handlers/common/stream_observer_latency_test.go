package common

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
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
	profile := autopilot.RequestProfile{Model: "model-a", TaskClass: autopilot.TaskClassWorker, Streaming: true, Operation: "completion", EstTokens: 2000}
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
	if gotIdentity.ChannelUID != "channel-a" || gotIdentity.Protocol != "responses" || gotIdentity.Model != "model-a" || gotIdentity.Effort != "medium" || gotIdentity.RequestClass != "worker/1-10k/text" {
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

// Exercise the production success callback and the real candidate filter against
// the same estimator, rather than seeding a candidate identity by hand.
func TestStreamingLatencySuccessFeedsShadowBaseline(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const model = "model-a"
	upstreams := []config.UpstreamConfig{
		{ChannelUID: "slow", BaseURL: "https://slow.invalid", ServiceType: "responses", APIKeys: []string{"fixture-slow"}},
		{ChannelUID: "fast", BaseURL: "https://fast.invalid", ServiceType: "responses", APIKeys: []string{"fixture-fast"}},
	}
	cm, _, _, cleanup := newTestFailoverDependencies(t, upstreams[0])
	defer cleanup()
	trace, err := autopilot.NewTraceStoreWithDB(nil)
	if err != nil {
		t.Fatal(err)
	}
	router := autopilot.NewSmartRouter(nil, nil, trace, cm)
	SetLatencyObservationHook(func(id autopilot.LatencyIdentity, cohort autopilot.LatencyCohort, observation autopilot.LatencyObservation) {
		if !router.ObserveLatency(id, cohort, observation) {
			t.Errorf("success observation rejected: %v", observation)
		}
	})
	t.Cleanup(func() { SetLatencyObservationHook(nil) })
	profile := autopilot.RequestProfile{Model: model, ChannelKind: "responses", Operation: "completion", EstTokens: 2000, Streaming: true}
	channels := []scheduler.ChannelInfo{{Index: 0, ActualModel: model}, {Index: 1, ActualModel: model}}
	observe := func(u config.UpstreamConfig, latency time.Duration) {
		for i := 0; i < 8; i++ {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			req := httptest.NewRequest("POST", "/v1/responses", nil)
			c.Request = req.WithContext(autopilot.ContextWithRequestProfile(req.Context(), profile))
			store := metrics.NewChannelLogStore()
			at := time.Now()
			StartStreamTimeoutObservation(c, store, "fixture", "attempt", at.Add(-time.Second))
			SetStreamAttemptStartedAt(c, at.Add(-latency))
			GetStreamTimeoutObserver(c).MarkFirstContent(at)
			RecordLatencyObservationFromSuccess(c, u.ChannelUID, u.BaseURL, u.APIKeys[0], "responses", model, "")
		}
	}
	run := func() ([]scheduler.ChannelInfo, map[string]*autopilot.LatencyShadowEvidence) {
		t.Helper()
		filter := router.CandidateFilterFor(&profile)
		if filter == nil {
			t.Fatal("missing candidate filter")
		}
		out, err := filter(channels, func(c scheduler.ChannelInfo) *config.UpstreamConfig { return &upstreams[c.Index] }, func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true })
		if err != nil || len(out) != 2 {
			t.Fatalf("candidate filter: out=%v err=%v", out, err)
		}
		recent := trace.ListRecent(1)
		if len(recent) != 1 {
			t.Fatal("missing routing trace")
		}
		evidence := map[string]*autopilot.LatencyShadowEvidence{}
		for _, c := range recent[0].Candidates {
			evidence[c.ChannelUID] = c.LatencyShadow
		}
		return out, evidence
	}
	legacy, _ := run()
	observe(upstreams[0], 70*time.Second)
	_, first := run()
	if slow := first["slow"]; slow == nil || slow.State != autopilot.LatencyStateUnknown || slow.LatencyMs != 70000 || slow.SampleWeight <= 0 || slow.BaselineMs != 0 {
		t.Fatalf("single route should have evidence but no comparable baseline: %+v", slow)
	}
	observe(upstreams[1], 10*time.Second)
	actual, both := run()
	if actual[0].Index != legacy[0].Index || actual[1].Index != legacy[1].Index {
		t.Fatalf("shadow changed actual route order: before=%v after=%v", legacy, actual)
	}
	for uid, want := range map[string]struct {
		latency int64
		rank    int
	}{"slow": {70000, 2}, "fast": {10000, 1}} {
		got := both[uid]
		if got == nil || got.State != autopilot.LatencyStateKnown || got.LatencyMs != want.latency || got.BaselineMs != 40000 || got.Rank != want.rank {
			t.Errorf("%s: expected known baseline and shadow rank %d, got %+v", uid, want.rank, got)
		}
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
func TestLatencyTimeoutEvidenceRequiresLivePrecontentAttempt(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	req := httptest.NewRequest("POST", "/v1/chat/completions", nil)
	p := autopilot.RequestProfile{Model: "m", TaskClass: autopilot.TaskClassWorker, Streaming: true, Operation: "completion", EstTokens: 100}
	ctx, cancel := context.WithCancel(autopilot.ContextWithRequestProfile(req.Context(), p))
	defer cancel()
	c.Request = req.WithContext(ctx)
	var seen []autopilot.LatencyObservation
	SetLatencyObservationHook(func(_ autopilot.LatencyIdentity, _ autopilot.LatencyCohort, o autopilot.LatencyObservation) {
		seen = append(seen, o)
	})
	defer SetLatencyObservationHook(nil)
	send := func() {
		recordPrecontentTimeout(c, "ch_a", "https://a.invalid", "test-key", "responses", "m", "", 5000)
	}
	SetStreamAttemptStartedAt(c, time.Now().Add(-6*time.Second))
	StartStreamTimeoutObservation(c, metrics.NewChannelLogStore(), "fixture", "id", time.Now().Add(-5*time.Second))
	send()
	if len(seen) != 0 {
		t.Fatal("not dispatched")
	}
	MarkRoutingAttemptDispatched(c)
	send()
	if len(seen) != 1 || seen[0].FirstContentMs != 0 || seen[0].WaitBudgetMs != 5000 || seen[0].Outcome != autopilot.LatencyOutcomeQualifiedTimeout {
		t.Fatalf("timeout=%+v", seen)
	}
	GetStreamTimeoutObserver(c).MarkFirstContent(time.Now())
	send()
	StartStreamTimeoutObservation(c, metrics.NewChannelLogStore(), "fixture", "id2", time.Now().Add(-6*time.Second))
	cancel()
	send()
	if len(seen) != 1 {
		t.Fatal("postcontent or cancellation counted")
	}
}
