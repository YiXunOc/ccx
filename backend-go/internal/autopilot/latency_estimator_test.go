package autopilot

import (
	"fmt"
	"math"
	"sync"
	"testing"
	"time"
)

func TestLatencyEstimatorBuildsBalancedCohortBaseline(t *testing.T) {
	now := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	estimator := NewLatencyEstimator(LatencyEstimatorConfig{HalfLife: time.Hour})
	cohort := LatencyCohort{Model: "m", Protocol: "responses", Effort: "medium", RequestClass: "worker-small"}
	identities := []LatencyIdentity{
		{ChannelUID: "route-a", Protocol: "responses", EndpointUID: "e-a", KeyHash: "ka", Model: "m", Effort: "medium", RequestClass: "worker-small"},
		{ChannelUID: "route-b", Protocol: "responses", EndpointUID: "e-b", KeyHash: "kb", Model: "m", Effort: "medium", RequestClass: "worker-small"},
		{ChannelUID: "route-c", Protocol: "responses", EndpointUID: "e-c", KeyHash: "kc", Model: "m", Effort: "medium", RequestClass: "worker-small"},
	}
	latencies := []int64{10000, 20000, 90000}
	for i, identity := range identities {
		for n := 0; n < 8; n++ {
			estimator.Observe(identity, cohort, LatencyObservation{FirstContentMs: latencies[i], At: now, Outcome: LatencyOutcomeSuccess})
		}
	}
	if got, ok := estimator.CohortBaseline(cohort, now.Add(9*time.Second)); !ok || got != 20000 {
		t.Fatalf("baseline=(%d,%v), want balanced median of routes 20s,true", got, ok)
	}
}

func TestLatencyEstimatorRequiresTwoWellObservedRoutesForBaseline(t *testing.T) {
	now := time.Now().UTC()
	estimator := NewLatencyEstimator(LatencyEstimatorConfig{})
	cohort := LatencyCohort{Model: "m", Protocol: "responses", Effort: "medium", RequestClass: "worker-small"}
	identity := LatencyIdentity{ChannelUID: "route-a", Protocol: "responses", EndpointUID: "e-a", KeyHash: "ka", Model: "m", Effort: "medium", RequestClass: "worker-small"}
	for n := 0; n < 12; n++ {
		estimator.Observe(identity, cohort, LatencyObservation{FirstContentMs: 5000, At: now.Add(time.Duration(n) * time.Second), Outcome: LatencyOutcomeSuccess})
	}
	if got, ok := estimator.CohortBaseline(cohort, now.Add(13*time.Second)); ok || got != 0 {
		t.Fatalf("single route must not define cohort baseline: (%d,%v)", got, ok)
	}
}

func TestLatencyEstimatorUsesRecentEffectiveContentEvidence(t *testing.T) {
	now := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	estimator := NewLatencyEstimator(LatencyEstimatorConfig{})
	identity := LatencyIdentity{ChannelUID: "physical-a", Protocol: "responses", EndpointUID: "endpoint-a", KeyHash: "kh-a", Model: "model-a", Effort: "medium", RequestClass: "worker-small"}
	cohort := LatencyCohort{Model: "model-a", Protocol: "responses", Effort: "medium", RequestClass: "worker-small", BaselineMs: 10000}
	if !estimator.Observe(identity, cohort, LatencyObservation{FirstContentMs: 70000, At: now, Outcome: LatencyOutcomeSuccess}) {
		t.Fatal("first valid observation was not accepted")
	}
	first := estimator.Score(identity, cohort, now)
	if first.State != LatencyStateKnown || first.EffectiveWeight <= 0 || first.Score >= 1 {
		t.Fatalf("first slow observation should create modest negative evidence: %+v", first)
	}
	estimator.Observe(identity, cohort, LatencyObservation{FirstContentMs: 5000, At: now.Add(time.Second), Outcome: LatencyOutcomeSuccess})
	recovered := estimator.Score(identity, cohort, now.Add(time.Second))
	if recovered.Score <= first.Score {
		t.Fatalf("fresh fast evidence should improve score: slow=%+v recovered=%+v", first, recovered)
	}
	expired := estimator.Score(identity, cohort, now.Add(31*time.Minute))
	if expired.State != LatencyStateUnknown || math.Abs(expired.Score-1) > 1e-9 {
		t.Fatalf("expired evidence should become neutral/unknown: %+v", expired)
	}
}

func TestLatencyEstimatorIsolatesActualRoutingIdentity(t *testing.T) {
	now := time.Now().UTC()
	estimator := NewLatencyEstimator(LatencyEstimatorConfig{})
	cohort := LatencyCohort{Model: "model-a", Protocol: "responses", Effort: "medium", RequestClass: "worker-small"}
	base := LatencyIdentity{ChannelUID: "physical-a", Protocol: "responses", EndpointUID: "endpoint-a", KeyHash: "kh-a", Model: "model-a", Effort: "medium", RequestClass: "worker-small"}
	otherKey, otherEndpoint, otherModel := base, base, base
	otherKey.KeyHash = "kh-b"
	otherEndpoint.EndpointUID = "endpoint-b"
	otherModel.Model = "model-b"
	for i := 0; i < 8; i++ {
		estimator.Observe(base, cohort, LatencyObservation{FirstContentMs: 90000, At: now.Add(time.Duration(i) * time.Second), Outcome: LatencyOutcomeSuccess})
	}
	for name, identity := range map[string]LatencyIdentity{"other key": otherKey, "other endpoint": otherEndpoint, "other model": otherModel} {
		got := estimator.Score(identity, cohort, now.Add(10*time.Second))
		if got.State != LatencyStateUnknown || got.Score != 1 {
			t.Errorf("%s must not inherit latency evidence: %+v", name, got)
		}
	}
}

func TestLatencyEstimatorDoesNotTreatCancellationAsSlowSample(t *testing.T) {
	now := time.Now().UTC()
	estimator := NewLatencyEstimator(LatencyEstimatorConfig{})
	identity := LatencyIdentity{ChannelUID: "p", Protocol: "responses", EndpointUID: "e", KeyHash: "k", Model: "m", Effort: "medium", RequestClass: "worker-small"}
	cohort := LatencyCohort{Model: "m", Protocol: "responses", Effort: "medium", RequestClass: "worker-small", BaselineMs: 10000}
	estimator.Observe(identity, cohort, LatencyObservation{At: now, Outcome: LatencyOutcomeCancelled})
	got := estimator.Score(identity, cohort, now)
	if got.State != LatencyStateUnknown || got.EffectiveWeight != 0 || got.Score != 1 {
		t.Fatalf("cancelled attempt should not create slow evidence: %+v", got)
	}
}

func TestLatencyScoreUsesSameCohortBaselineAndBoundedConfidence(t *testing.T) {
	now := time.Now().UTC()
	estimator := NewLatencyEstimator(LatencyEstimatorConfig{})
	cohort := LatencyCohort{Model: "m", Protocol: "responses", Effort: "medium", RequestClass: "worker-small", BaselineMs: 10000}
	fast := LatencyIdentity{ChannelUID: "fast", Protocol: "responses", EndpointUID: "e1", KeyHash: "k1", Model: "m", Effort: "medium", RequestClass: "worker-small"}
	slow := LatencyIdentity{ChannelUID: "slow", Protocol: "responses", EndpointUID: "e2", KeyHash: "k2", Model: "m", Effort: "medium", RequestClass: "worker-small"}
	for i := 0; i < 10; i++ {
		estimator.Observe(fast, cohort, LatencyObservation{FirstContentMs: 10000, At: now.Add(time.Duration(i) * time.Second), Outcome: LatencyOutcomeSuccess})
		estimator.Observe(slow, cohort, LatencyObservation{FirstContentMs: 70000, At: now.Add(time.Duration(i) * time.Second), Outcome: LatencyOutcomeSuccess})
	}
	fastScore := estimator.Score(fast, cohort, now.Add(11*time.Second))
	slowScore := estimator.Score(slow, cohort, now.Add(11*time.Second))
	if fastScore.Score <= slowScore.Score {
		t.Fatalf("same-cohort fast route should score above slow route: fast=%+v slow=%+v", fastScore, slowScore)
	}
	if fastScore.Score > 2 || fastScore.Score < 0 || slowScore.Score > 2 || slowScore.Score < 0 {
		t.Fatalf("scores must stay in [0,2]: fast=%+v slow=%+v", fastScore, slowScore)
	}
	if fastScore.BaselineMs <= 0 || slowScore.BaselineMs != fastScore.BaselineMs {
		t.Fatalf("comparable candidates must share a frozen cohort baseline: fast=%+v slow=%+v", fastScore, slowScore)
	}
}

func TestLatencyEstimatorReclaimsExpiredIdentities(t *testing.T) {
	now := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	e := NewLatencyEstimator(LatencyEstimatorConfig{MaxAge: time.Minute})
	cohort := LatencyCohort{Model: "m", Protocol: "responses", Effort: "medium", RequestClass: "worker-small", BaselineMs: 1000}
	stale := LatencyIdentity{ChannelUID: "stale", Protocol: "responses", EndpointUID: "e", KeyHash: "k", Model: "m", Effort: "medium", RequestClass: "worker-small"}
	fresh := stale
	fresh.ChannelUID = "fresh"
	e.Observe(stale, cohort, LatencyObservation{At: now, FirstContentMs: 100, Outcome: LatencyOutcomeSuccess})
	e.Observe(fresh, cohort, LatencyObservation{At: now.Add(2 * time.Minute), FirstContentMs: 200, Outcome: LatencyOutcomeSuccess})
	if _, ok := e.samples[stale]; ok {
		t.Fatal("expired identity still retained after a later observation")
	}
	if got := e.Score(fresh, cohort, now.Add(2*time.Minute)); got.State != LatencyStateKnown {
		t.Fatalf("fresh evidence lost while reclaiming expired identities: %+v", got)
	}
}

func TestLatencyEstimatorBoundsIdentitiesAndEvictsOldest(t *testing.T) {
	now := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	e := NewLatencyEstimator(LatencyEstimatorConfig{MaxAge: 24 * time.Hour})
	cohort := LatencyCohort{Model: "m", Protocol: "responses", Effort: "medium", RequestClass: "worker-small", BaselineMs: 1000}
	id := LatencyIdentity{Protocol: "responses", EndpointUID: "e", KeyHash: "k", Model: "m", Effort: "medium", RequestClass: "worker-small"}
	id.ChannelUID = "oldest"
	e.Observe(id, cohort, LatencyObservation{At: now, FirstContentMs: 100, Outcome: LatencyOutcomeSuccess})
	for i := 1; i <= 10000; i++ {
		id.ChannelUID = fmt.Sprintf("channel-%d", i)
		e.Observe(id, cohort, LatencyObservation{At: now.Add(time.Duration(i) * time.Millisecond), FirstContentMs: 100, Outcome: LatencyOutcomeSuccess})
	}
	if got := len(e.samples); got != 10000 {
		t.Fatalf("identities=%d, want 10000", got)
	}
	id.ChannelUID = "oldest"
	if _, ok := e.samples[id]; ok {
		t.Fatal("oldest identity was not evicted")
	}
	id.ChannelUID = "channel-10000"
	if got := e.Score(id, cohort, now.Add(10*time.Second)); got.State != LatencyStateKnown {
		t.Fatalf("new identity was not retained: %+v", got)
	}
}

func TestLatencyEstimatorConcurrentSnapshotAndBoundedObservations(t *testing.T) {
	now := time.Now().UTC()
	e := NewLatencyEstimator(LatencyEstimatorConfig{})
	cohort := LatencyCohort{Model: "m", Protocol: "responses", Effort: "medium", RequestClass: "worker-small", BaselineMs: 1000}
	id := LatencyIdentity{ChannelUID: "shared", Protocol: "responses", EndpointUID: "e", KeyHash: "k", Model: "m", Effort: "medium", RequestClass: "worker-small"}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 300; i++ {
			e.Observe(id, cohort, LatencyObservation{At: now.Add(time.Duration(i) * time.Millisecond), FirstContentMs: 100, Outcome: LatencyOutcomeSuccess})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 300; i++ {
			e.Score(id, cohort, now.Add(time.Duration(i)*time.Millisecond))
			e.CohortBaseline(cohort, now.Add(time.Duration(i)*time.Millisecond))
		}
	}()
	wg.Wait()
	if got := len(e.samples[id]); got != 256 {
		t.Fatalf("samples for shared identity=%d, want 256", got)
	}
}

func TestLatencyEstimatorEligibleTimeoutIsSeparateFromCancellation(t *testing.T) {
	now := time.Now().UTC()
	estimator := NewLatencyEstimator(LatencyEstimatorConfig{})
	identity := LatencyIdentity{ChannelUID: "p", Protocol: "responses", EndpointUID: "e", KeyHash: "k", Model: "m", Effort: "medium", RequestClass: "worker-small"}
	cohort := LatencyCohort{Model: "m", Protocol: "responses", Effort: "medium", RequestClass: "worker-small", BaselineMs: 10000}
	estimator.Observe(identity, cohort, LatencyObservation{At: now, WaitBudgetMs: 60000, Outcome: LatencyOutcomeQualifiedTimeout})
	got := estimator.Score(identity, cohort, now)
	if got.State != LatencyStateKnown || got.TimeoutWeight <= 0 || got.Score >= 1 || got.EffectiveWeight != 0 {
		t.Fatalf("qualified pre-content timeout should be tracked separately without a fake latency sample: %+v", got)
	}
}
