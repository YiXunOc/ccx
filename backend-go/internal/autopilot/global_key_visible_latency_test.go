package autopilot

import (
	"math"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
)

func TestGlobalKeyVisibleQualityReplacesOneSpeedTerm(t *testing.T) {
	est := LatencyEstimate{LatencyMs: 30000, EffectiveWeight: 8}
	if d, ok := globalKeyVisibleQualityDelta(1.5, providerQualityEvidence{}, est); !ok || math.Abs(d-.045) > 1e-9 {
		t.Fatalf("speed only delta: %v, %v", d, ok)
	}
	q := providerQualityEvidence{known: true, source: "probe", score: .85, confidence: .8, probeDimensions: &ProviderQualityDimensions{Latency: 1}}
	delta, ok := globalKeyVisibleQualityDelta(1.5, q, est)
	old := 1.5 * .8 * (.5 - q.score)
	// The baseline includes a -.09 speed reward. Replace it with a .045 penalty.
	if !ok || math.Abs(delta-.135) > 1e-9 || math.Abs(old+delta-(-.285)) > 1e-9 {
		t.Fatalf("replacement: old=%v delta=%v ok=%v", old, delta, ok)
	}
	q.probeDimensions = nil
	if _, ok := globalKeyVisibleQualityDelta(1.5, q, est); ok {
		t.Fatal("guessed the speed dimension of a legacy total")
	}
	q.source = "user_feedback"
	q.probeDimensions = &ProviderQualityDimensions{Latency: 1}
	if _, ok := globalKeyVisibleQualityDelta(1.5, q, est); ok {
		t.Fatal("overrode manual feedback")
	}
}

func TestGlobalKeyVisibleLatencyEvidenceDoesNotMixClocksOrBindings(t *testing.T) {
	p := RequestProfile{Model: "m", Streaming: true, ChannelKind: "responses", Operation: "completion", TaskClass: TaskClassWorker, EstTokens: 80}
	id, co, ok := StreamingLatencyIdentity(&p, "route", "responses", "endpoint", "key", "m", "high")
	if !ok {
		t.Fatal("invalid fixture")
	}
	now := time.Now()
	estimator := NewLatencyEstimator(LatencyEstimatorConfig{})
	r := routingQualityReader{latency: estimator}
	for i := 0; i < 8; i++ {
		estimator.Observe(id, co, LatencyObservation{At: now, FirstContentMs: 1000, Outcome: LatencyOutcomeSuccess})
		estimator.Observe(id, co, LatencyObservation{At: now, FirstContentMs: 1000, FirstVisibleTextMs: 40000, Outcome: LatencyOutcomeSuccess})
	}
	estimator.Observe(id, co, LatencyObservation{At: now, WaitBudgetMs: 20000, FirstVisibleTextMs: 1, Outcome: LatencyOutcomeQualifiedTimeout})
	other := id
	other.EndpointUID = "sibling"
	pts := map[LatencyIdentity][]latencySample{id: nil, other: nil}
	r.snapshotLatency(pts)
	policy := config.LatencyScoringConfig{}
	if v := r.estimateVisibleText(pts[id], now, policy); v.LatencyMs != 40000 || v.EffectiveWeight != 8 {
		t.Fatalf("mixed evidence: %+v", v)
	}
	if l := r.estimateLatency(pts[id], now, policy); l.LatencyMs != 1000 || l.EffectiveWeight != 16 {
		t.Fatalf("old units changed: %+v", l)
	}
	if v := r.estimateVisibleText(pts[other], now, policy); v.EffectiveWeight != 0 {
		t.Fatal("borrowed sibling evidence")
	}
	if v := r.estimateVisibleText(pts[id], now.Add(time.Minute*10), policy); v.EffectiveWeight >= policy.MinimumWeight() {
		t.Fatalf("decay did not lower readiness: %+v", v)
	}
	if v := r.estimateVisibleText(pts[id], now.Add(time.Minute*31), policy); v.LatencyMs != 0 {
		t.Fatal("expired evidence was used")
	}
}
