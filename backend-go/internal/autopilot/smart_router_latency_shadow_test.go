package autopilot

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

func TestStreamingLatencyShadowDoesNotChangeSelection(t *testing.T) {
	now := time.Now()
	trace := createTestTraceStore(t)
	r := NewSmartRouter(nil, nil, trace, nil)
	p := &RequestProfile{Model: "model-a", ChannelKind: "responses", Operation: "completion", TaskClass: TaskClassWorker, EstTokens: 2000, Streaming: true}
	upstreams := []config.UpstreamConfig{
		{ChannelUID: "slow", BaseURL: "https://slow.invalid", ServiceType: "responses", APIKeys: []string{"fixture-a"}},
		{ChannelUID: "fast", BaseURL: "https://fast.invalid", ServiceType: "responses", APIKeys: []string{"fixture-b"}},
	}
	for i, upstream := range upstreams {
		kh := KeyHashFromAPIKey(upstream.APIKeys[0])
		id := LatencyIdentity{ChannelUID: upstream.ChannelUID, Protocol: "responses", EndpointUID: GenerateEndpointUID(upstream.ChannelUID, upstream.BaseURL, kh), KeyHash: kh, Model: p.Model, Effort: "unknown", RequestClass: "worker/1-10k/text"}
		for n := 0; n < 8; n++ {
			r.ObserveLatency(id, LatencyCohort{Model: id.Model, Protocol: id.Protocol, Effort: id.Effort, RequestClass: id.RequestClass}, LatencyObservation{FirstContentMs: []int64{70000, 10000}[i], At: now, Outcome: LatencyOutcomeSuccess})
		}
	}
	channels := []scheduler.ChannelInfo{{Index: 0, ActualModel: p.Model}, {Index: 1, ActualModel: p.Model}}
	run := func() ([]scheduler.ChannelInfo, []RoutingCandidate) {
		t.Helper()
		out, err := r.executeFilter(channels, func(c scheduler.ChannelInfo) *config.UpstreamConfig { return &upstreams[c.Index] }, func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true }, p, DefaultTaskWeights()[TaskClassWorker], nil, RoutingModeAuto, trace, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		traces := trace.ListRecent(10)
		return out, traces[0].Candidates
	}
	p.Streaming = false
	legacy, candidates := run()
	if len(legacy) != 2 || len(candidates) != 2 || candidates[0].LatencyShadow != nil {
		t.Fatalf("nonstream: %v %+v", legacy, candidates)
	}
	p.Streaming = true
	actual, candidates := run()
	if len(actual) != 2 || actual[0].Index != legacy[0].Index {
		t.Fatalf("shadow changed route: legacy=%v actual=%v", legacy, actual)
	}
	if len(candidates) != 2 {
		t.Fatalf("got %d candidates", len(candidates))
	}
	for _, candidate := range candidates {
		evidence := candidate.LatencyShadow
		if evidence == nil || evidence.BaselineMs != 40000 || evidence.State != LatencyStateKnown {
			t.Fatalf("unexpected shadow evidence for %s: %+v", candidate.ChannelUID, evidence)
		}
		if candidate.ChannelUID == "fast" && evidence.Rank != 1 || candidate.ChannelUID == "slow" && evidence.Rank != 2 {
			t.Fatalf("unexpected shadow rank for %s: %+v", candidate.ChannelUID, evidence)
		}
	}
}

func TestLatencyRecheckCandidatesRequireRequestSampling(t *testing.T) {
	cm, cleanup := createTestConfigManager(t, config.Config{AutopilotRouting: config.AutopilotRoutingConfig{
		LatencyRecheck: &config.LatencyRecheckConfig{Enabled: true, SamplePercent: 1, DailyBudgetUSD: 1},
	}})
	defer cleanup()
	r := NewSmartRouter(nil, nil, createTestTraceStore(t), cm)
	p := &RequestProfile{Model: "sample-model", ChannelKind: "responses", Operation: "completion", TaskClass: TaskClassWorker, EstTokens: 100, Streaming: true}
	us := []config.UpstreamConfig{{ChannelUID: "a", BaseURL: "https://a.invalid", ServiceType: "responses", APIKeys: []string{"fixture-a"}}, {ChannelUID: "b", BaseURL: "https://b.invalid", ServiceType: "responses", APIKeys: []string{"fixture-b"}}}
	channels := []scheduler.ChannelInfo{{Index: 0, Route: scheduler.ChannelRouteRef{Kind: "responses", Index: 0, ChannelUID: "a"}}, {Index: 1, Route: scheduler.ChannelRouteRef{Kind: "responses", Index: 1, ChannelUID: "b"}}}
	for _, sampled := range []bool{false, true} {
		p.LatencyTrialSampled = sampled
		out, err := r.executeFilter(channels, func(ch scheduler.ChannelInfo) *config.UpstreamConfig { return &us[ch.Index] }, func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true }, p, DefaultTaskWeights()[TaskClassWorker], nil, RoutingModeAuto, nil, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range out {
			if !sampled && (row.LatencyRecheck != nil || len(row.RecheckAlternatives) != 0) {
				t.Fatal("unsampled request built trial candidates")
			}
		}
	}
}

func TestLatencyReplacementKeepsReliabilityPenalty(t *testing.T) {
	entry := channelScoreEntry{ScoringCandidate: ScoringCandidate{ChannelUID: "route-c", LatencyDegraded: true}}
	ctx := ScoringContext{Weights: DefaultTaskWeights()[TaskClassWorker]}
	before := ScoreCandidate(entry.ScoringCandidate, ctx)
	se := scoredChannelEntry{entry: entry, scored: before}
	got := latencyReplacement(se, ctx, 1)
	if got.Penalty < before.Penalty || got.Score > before.Score+ctx.Weights.WSpeed*2 {
		t.Fatalf("replacement erased reliability penalty: before=%+v after=%+v", before, got)
	}
}

func TestStreamingLatencyShadowRequiresPerRouteEvidenceBeforeKnown(t *testing.T) {
	now := time.Now()
	trace := createTestTraceStore(t)
	cm, cleanup := createTestConfigManager(t, config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyScoring: config.LatencyScoringConfig{Mode: "active"}}})
	defer cleanup()
	r := NewSmartRouter(nil, nil, trace, cm)
	p := &RequestProfile{Model: "model-a", ChannelKind: "responses", Operation: "completion", TaskClass: TaskClassWorker, EstTokens: 2000, Streaming: true}
	upstreams := []config.UpstreamConfig{
		{ChannelUID: "route-a", BaseURL: "https://a.invalid", ServiceType: "responses", APIKeys: []string{"fixture-a"}},
		{ChannelUID: "route-b", BaseURL: "https://b.invalid", ServiceType: "responses", APIKeys: []string{"fixture-b"}},
		{ChannelUID: "route-c", BaseURL: "https://c.invalid", ServiceType: "responses", APIKeys: []string{"fixture-c"}},
	}
	observe := func(index, count int, latency int64) {
		upstream := upstreams[index]
		keyHash := KeyHashFromAPIKey(upstream.APIKeys[0])
		id := LatencyIdentity{ChannelUID: upstream.ChannelUID, Protocol: "responses", EndpointUID: GenerateEndpointUID(upstream.ChannelUID, upstream.BaseURL, keyHash), KeyHash: keyHash, Model: p.Model, Effort: "unknown", RequestClass: "worker/1-10k/text"}
		cohort := LatencyCohort{Model: id.Model, Protocol: id.Protocol, Effort: id.Effort, RequestClass: id.RequestClass}
		for i := 0; i < count; i++ {
			if !r.ObserveLatency(id, cohort, LatencyObservation{FirstContentMs: latency, At: now, Outcome: LatencyOutcomeSuccess}) {
				t.Fatal("observation rejected")
			}
		}
	}
	observe(0, 6, 2000)
	observe(1, 6, 4000)
	observe(2, 1, 1000)
	channels := []scheduler.ChannelInfo{{Index: 0, ActualModel: p.Model}, {Index: 1, ActualModel: p.Model}, {Index: 2, ActualModel: p.Model}}
	out, err := r.executeFilter(channels, func(c scheduler.ChannelInfo) *config.UpstreamConfig { return &upstreams[c.Index] }, func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true }, p, DefaultTaskWeights()[TaskClassWorker], nil, RoutingModeAuto, trace, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 3 {
		t.Fatalf("routes=%d", len(out))
	}
	candidates := trace.ListRecent(1)[0].Candidates
	for _, candidate := range candidates {
		if candidate.ChannelUID != "route-c" {
			continue
		}
		h := candidate.LatencyShadow
		if h == nil || h.State != LatencyStateUnknown || h.Applied || h.SpeedSource != "neutral" || h.SpeedScore != 1 || h.TotalScore != candidate.TotalScore || h.LatencyMs != 1000 || h.SampleWeight <= 0 || h.SampleWeight >= 5 || h.Rank < 1 || h.BaselineMs != 3000 {
			t.Fatalf("under-sampled route treated as measured: %+v", h)
		}
		return
	}
	t.Fatal("missing under-sampled candidate")
}
func TestLatencyServingModesAcrossCompatibleRoutes(t *testing.T) {
	cm, cleanup := createTestConfigManager(t, config.Config{})
	defer cleanup()
	trace := createTestTraceStore(t)
	r := NewSmartRouter(nil, nil, trace, cm)
	p := &RequestProfile{Model: "arbitrary-model", ChannelKind: "chat", Operation: "completion", TaskClass: TaskClassWorker, EstTokens: 300, Streaming: true}
	us := []config.UpstreamConfig{{ChannelUID: "slow-a", BaseURL: "https://a.invalid", ServiceType: "openai", APIKeys: []string{"fixture-a"}}, {ChannelUID: "fast-b", BaseURL: "https://b.invalid", ServiceType: "responses", APIKeys: []string{"fixture-b"}}}
	var cs []scheduler.ChannelInfo
	for i, u := range us {
		k := []string{"chat", "responses"}[i]
		kh := KeyHashFromAPIKey(u.APIKeys[0])
		id, co, ok := StreamingLatencyIdentity(p, u.ChannelUID, k, GenerateEndpointUID(u.ChannelUID, u.BaseURL, kh), kh, p.Model, "")
		if !ok {
			t.Fatal("identity")
		}
		for j := 0; j < 10; j++ {
			r.ObserveLatency(id, co, LatencyObservation{FirstContentMs: []int64{5000, 100}[i], At: time.Now(), Outcome: LatencyOutcomeSuccess})
		}
		cs = append(cs, scheduler.ChannelInfo{Index: i, Route: scheduler.ChannelRouteRef{Index: i, Kind: k, ChannelUID: u.ChannelUID}, ActualModel: p.Model, ProtocolFidelity: []string{"native", "converted"}[i], ConversionPenalty: float64(i) * 10})
	}
	for _, tc := range []struct {
		mode  string
		first int
	}{{"shadow", 0}, {"active", 1}, {"off", 0}, {"shadow", 0}} {
		var cfg config.Config
		if err := json.Unmarshal([]byte(`{"latencyScoring":{"mode":"`+tc.mode+`"}}`), &cfg.AutopilotRouting); err != nil {
			t.Fatal(err)
		}
		cm.ReloadFromMemory(&cfg)
		result, err := r.executeFilter(cs, func(c scheduler.ChannelInfo) *config.UpstreamConfig { return &us[c.Index] }, func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true }, p, DefaultTaskWeights()[TaskClassWorker], nil, RoutingModeAuto, trace, nil, nil, nil)
		if err != nil || len(result) != 2 || result[0].Index != tc.first || result[0].PinnedKeyIdentity != "kh_"+KeyHashFromAPIKey(us[tc.first].APIKeys[0]) {
			t.Fatalf("mode=%s wrong route or key: %v %v", tc.mode, result, err)
		}
		tr := trace.ListRecent(1)[0]
		for _, v := range tr.Candidates {
			h := v.LatencyShadow
			if tc.mode == "off" {
				if h != nil {
					t.Fatal("off emitted shadow")
				}
				continue
			}
			if tc.mode == "active" && (h == nil || !h.Applied || v.ConversionPenalty != 0 || v.TotalScore != h.TotalScore) {
				t.Fatalf("active score inconsistent: %+v", h)
			}
			if h == nil || h.State != LatencyStateKnown || h.BaselineMs != 2550 {
				t.Fatalf("mode=%s evidence=%+v", tc.mode, h)
			}
		}
	}
}
func TestLatencyCanaryAndExpiry(t *testing.T) {
	p := &RequestProfile{SessionID: "session"}
	for _, v := range []struct {
		mode    string
		percent int
		want    bool
	}{{"canary", 0, false}, {"canary", 100, true}, {"canary", 101, false}, {"shadow", 100, false}, {"active", 0, true}, {"off", 100, false}} {
		if serveLatency(config.LatencyScoringConfig{Mode: v.mode, CanaryPercent: v.percent}, p) != v.want {
			t.Fatal(v)
		}
	}
}
func TestLatencyBaselineDoesNotCountTwoKeysAsTwoChannels(t *testing.T) {
	e := NewLatencyEstimator(LatencyEstimatorConfig{})
	now := time.Now()
	p := &RequestProfile{Operation: "completion", Streaming: true, EstTokens: 40, TaskClass: TaskClassWorker}
	var g LatencyCohort
	for _, key := range []string{"a", "b"} {
		id, c, _ := StreamingLatencyIdentity(p, "single", "responses", "ep"+key, key, "model", "")
		g = c
		for i := 0; i < 7; i++ {
			e.Observe(id, c, LatencyObservation{Outcome: LatencyOutcomeSuccess, FirstContentMs: 100, At: now})
		}
	}
	if _, ok := e.CohortBaseline(g, now); ok {
		t.Fatal("two Keys on one channel established a baseline")
	}
}
func TestLatencyServingNeutralPreservesPenaltyAcrossShadowActivePreview(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyScoring: config.LatencyScoringConfig{Mode: "shadow"}}, ResponsesUpstream: []config.UpstreamConfig{
		{Name: "slow", ChannelUID: "slow", BaseURL: "https://slow.invalid", Status: "active", ServiceType: "responses", APIKeys: []string{"fixture-slow"}},
		{Name: "fast", ChannelUID: "fast", BaseURL: "https://fast.invalid", Status: "active", ServiceType: "responses", APIKeys: []string{"fixture-fast"}},
		{Name: "cold", ChannelUID: "cold", BaseURL: "https://cold.invalid", Status: "active", ServiceType: "responses", APIKeys: []string{"fixture-cold"}},
	}}
	cm, done := createTestConfigManager(t, cfg)
	defer done()
	store := newTestProfileStore(t)
	if store == nil {
		t.Fatal("profile store unavailable")
	}
	trace := createTestTraceStore(t)
	r := NewSmartRouter(store, nil, trace, cm)
	now := time.Now()
	r.now = func() time.Time { return now }
	p := &RequestProfile{Model: "sample-any-model", Operation: "completion", ChannelKind: "responses", TaskClass: TaskClassWorker, EstTokens: 200, Streaming: true}
	ClassifyAndFill(p, BuildClassifierInput(p))
	ids := make([]LatencyIdentity, len(cfg.ResponsesUpstream))
	cohorts := make([]LatencyCohort, len(cfg.ResponsesUpstream))
	for i, u := range cfg.ResponsesUpstream {
		kh := KeyHashFromAPIKey(u.APIKeys[0])
		ep := GenerateEndpointUID(u.ChannelUID, u.BaseURL, kh)
		health := HealthStateHealthy
		if i == 2 {
			health = HealthStateDegraded
		}
		if err := store.Upsert(&KeyEndpointProfile{EndpointUID: ep, ChannelUID: u.ChannelUID, ChannelKind: "responses", BaseURL: u.BaseURL, KeyHash: kh, HealthState: health, SpeedTier: []SpeedTier{SpeedTierSlow, SpeedTierFast, SpeedTierFast}[i]}); err != nil {
			t.Fatal(err)
		}
		id, cohort, ok := StreamingLatencyIdentity(p, u.ChannelUID, "responses", ep, kh, p.Model, "")
		if !ok {
			t.Fatal("invalid latency identity")
		}
		ids[i], cohorts[i] = id, cohort
		count := []int{8, 8, 0}[i]
		for n := 0; n < count; n++ {
			if !r.ObserveLatency(id, cohort, LatencyObservation{Outcome: LatencyOutcomeSuccess, FirstContentMs: []int64{4000, 200, 100}[i], At: now}) {
				t.Fatal("observation rejected")
			}
		}
	}
	channels := []scheduler.ChannelInfo{
		{Index: 0, ActualModel: p.Model, Route: scheduler.ChannelRouteRef{Kind: "responses", Index: 0, ChannelUID: "slow"}},
		{Index: 1, ActualModel: p.Model, Route: scheduler.ChannelRouteRef{Kind: "responses", Index: 1, ChannelUID: "fast"}},
		{Index: 2, ActualModel: p.Model, Route: scheduler.ChannelRouteRef{Kind: "responses", Index: 2, ChannelUID: "cold"}},
	}
	run := func(mode string, wantSamples float64) {
		t.Helper()
		cfg.AutopilotRouting.LatencyScoring.Mode = mode
		cm.ReloadFromMemory(&cfg)
		out, err := r.executeFilter(channels, func(ch scheduler.ChannelInfo) *config.UpstreamConfig { return &cfg.ResponsesUpstream[ch.Index] }, func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true }, p, DefaultTaskWeights()[TaskClassWorker], nil, RoutingModeAuto, trace, nil, nil, nil)
		if err != nil || len(out) != 3 {
			t.Fatalf("mode=%s routes=%v err=%v", mode, out, err)
		}
		rows := trace.ListRecent(1)[0].Candidates
		if len(rows) != 3 {
			t.Fatalf("mode=%s candidates=%+v", mode, rows)
		}
		byUID := make(map[string]RoutingCandidate, len(rows))
		for _, row := range rows {
			byUID[row.ChannelUID] = row
		}
		slow, fast, cold := byUID["slow"], byUID["fast"], byUID["cold"]
		if cold.LatencyShadow == nil || fast.LatencyShadow == nil || slow.LatencyShadow == nil {
			t.Fatalf("mode=%s missing shadow: %+v", mode, rows)
		}
		if h := cold.LatencyShadow; h.State != LatencyStateUnknown || h.Applied || h.SpeedSource != "neutral" || h.SpeedScore != 1 || h.BaselineMs != 2100 || (wantSamples == 0 && h.SampleWeight != 0) || (wantSamples == 1 && (h.SampleWeight <= 0 || h.SampleWeight >= 5 || h.LatencyMs != 100)) || h.Rank != 3 {
			t.Fatalf("mode=%s under-sampled candidate: %+v", mode, h)
		}
		if wantSamples == 0 && cold.LatencyShadow.LatencyMs != 0 {
			t.Fatalf("zero-sample candidate has latency: %+v", cold.LatencyShadow)
		}
		if cold.Penalty-slow.Penalty != 5 || cold.LatencyShadow.TotalScore >= slow.LatencyShadow.TotalScore || fast.LatencyShadow.State != LatencyStateKnown || fast.LatencyShadow.SpeedSource != "measured" || slow.LatencyShadow.State != LatencyStateKnown {
			t.Fatalf("mode=%s penalty/ranking lost: slow=%+v fast=%+v cold=%+v", mode, slow, fast, cold)
		}
		if mode == "active" {
			if out[0].Index != 1 || out[2].Index != 2 || !fast.LatencyShadow.Applied || !slow.LatencyShadow.Applied || cold.Scores[2].Score != 1 || cold.TotalScore != cold.LatencyShadow.TotalScore {
				t.Fatalf("active scores/order: out=%v slow=%+v fast=%+v cold=%+v", out, slow, fast, cold)
			}
		} else if out[0].Index != 1 || fast.LatencyShadow.Applied || cold.Scores[2].Score != 2 || cold.TotalScore == cold.LatencyShadow.TotalScore {
			t.Fatalf("shadow changed serving score/order: out=%v fast=%+v cold=%+v", out, fast, cold)
		}
		if mode == "active" {
			plan := r.BuildPlanWithOptions(p, BuildPlanOptions{})
			if len(plan.Candidates) != 3 || plan.SelectedChannelUID != "fast" || plan.Candidates[2].ChannelUID != "cold" || plan.Candidates[2].Penalty-plan.Candidates[1].Penalty != 5 || plan.Candidates[2].SpeedScore != 1 || plan.Candidates[2].Score >= plan.Candidates[1].Score {
				t.Fatalf("preview differs from serving: plan=%+v cold=%+v", plan, cold)
			}
		}
	}
	r.latencyEstimator.mu.Lock()
	fastSamples := r.latencyEstimator.samples[ids[1]]
	delete(r.latencyEstimator.samples, ids[1])
	r.latencyEstimator.mu.Unlock()
	cfg.AutopilotRouting.LatencyScoring.Mode = "active"
	cm.ReloadFromMemory(&cfg)
	beforeBaseline, err := r.executeFilter(channels, func(ch scheduler.ChannelInfo) *config.UpstreamConfig { return &cfg.ResponsesUpstream[ch.Index] }, func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true }, p, DefaultTaskWeights()[TaskClassWorker], nil, RoutingModeAuto, trace, nil, nil, nil)
	if err != nil || len(beforeBaseline) != 3 {
		t.Fatalf("baseline-not-ready routes=%v err=%v", beforeBaseline, err)
	}
	for _, row := range trace.ListRecent(1)[0].Candidates {
		if h := row.LatencyShadow; h == nil || h.Applied || h.State != LatencyStateUnknown || h.SpeedSource != "legacy" || h.BaselineMs != 0 || h.TotalScore != row.TotalScore {
			t.Fatalf("baseline-not-ready did not retain legacy: %+v", row)
		}
		if row.ChannelUID == "cold" && row.Scores[2].Score != 2 {
			t.Fatalf("baseline-not-ready erased legacy speed: %+v", row)
		}
	}
	beforePlan := r.BuildPlanWithOptions(p, BuildPlanOptions{})
	if len(beforePlan.Candidates) != 3 || beforePlan.Candidates[2].ChannelUID != "cold" || beforePlan.Candidates[2].SpeedScore != 2 || beforePlan.Candidates[2].Penalty-beforePlan.Candidates[1].Penalty != 5 {
		t.Fatalf("baseline-not-ready preview changed legacy/penalty: %+v", beforePlan)
	}
	r.latencyEstimator.mu.Lock()
	r.latencyEstimator.samples[ids[1]] = fastSamples
	r.latencyEstimator.mu.Unlock()
	run("shadow", 0)
	run("active", 0)
	if !r.ObserveLatency(ids[2], cohorts[2], LatencyObservation{Outcome: LatencyOutcomeSuccess, FirstContentMs: 100, At: now}) {
		t.Fatal("low-sample observation rejected")
	}
	run("active", 1)
	r.latencyEstimator.mu.Lock()
	for id, points := range r.latencyEstimator.samples {
		stale := append([]latencySample(nil), points...)
		for i := range stale {
			stale[i].at = stale[i].at.Add(-31 * time.Minute)
		}
		r.latencyEstimator.samples[id] = stale
	}
	r.latencyEstimator.mu.Unlock()
	out, err := r.executeFilter(channels, func(ch scheduler.ChannelInfo) *config.UpstreamConfig { return &cfg.ResponsesUpstream[ch.Index] }, func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true }, p, DefaultTaskWeights()[TaskClassWorker], nil, RoutingModeAuto, trace, nil, nil, nil)
	if err != nil || len(out) != 3 {
		t.Fatalf("expired routes=%v err=%v", out, err)
	}
	rows := trace.ListRecent(1)[0].Candidates
	var fastPenalty float64
	for _, row := range rows {
		if row.ChannelUID == "fast" {
			fastPenalty = row.Penalty
		}
	}
	for _, row := range rows {
		if h := row.LatencyShadow; h == nil || h.Applied || h.State != LatencyStateUnknown || h.SpeedSource != "legacy" || h.BaselineMs != 0 || h.TotalScore != row.TotalScore {
			t.Fatalf("expired sample did not fall back to legacy for %s: %+v", row.ChannelUID, row)
		}
		if row.ChannelUID == "cold" && (row.Penalty-fastPenalty != 5 || row.Scores[2].Score != 2) {
			t.Fatalf("expired reliability/legacy speed lost: %+v", row)
		}
	}
	plan := r.BuildPlanWithOptions(p, BuildPlanOptions{})
	if len(plan.Candidates) != 3 || plan.Candidates[2].ChannelUID != "cold" || plan.Candidates[2].Penalty-plan.Candidates[1].Penalty != 5 || plan.Candidates[2].SpeedScore != 2 {
		t.Fatalf("expired preview did not fall back to legacy: %+v", plan)
	}
}

func TestLatencyPreviewUsesPhysicalIdentity(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyScoring: config.LatencyScoringConfig{Mode: "active"}}, ResponsesUpstream: []config.UpstreamConfig{
		{Name: "a", ChannelUID: "ch_slow", BaseURL: "https://a.invalid", Status: "active", ServiceType: "responses", APIKeys: []string{"test-a"}},
		{Name: "b", ChannelUID: "ch_fast", BaseURL: "https://b.invalid", Status: "active", ServiceType: "responses", APIKeys: []string{"test-b"}}}}
	cm, done := createTestConfigManager(t, cfg)
	defer done()
	r := NewSmartRouter(nil, nil, nil, cm)
	p := &RequestProfile{Model: "sample-any-model", Operation: "completion", ChannelKind: "responses", EstTokens: 200, Streaming: true}
	ClassifyAndFill(p, BuildClassifierInput(p))
	for i, u := range cfg.ResponsesUpstream {
		kh := KeyHashFromAPIKey(u.APIKeys[0])
		id, g, ok := StreamingLatencyIdentity(p, u.ChannelUID, "responses", GenerateEndpointUID(u.ChannelUID, u.BaseURL, kh), kh, p.Model, "")
		if !ok {
			t.Fatal("identity")
		}
		for n := 0; n < 15; n++ {
			r.ObserveLatency(id, g, LatencyObservation{Outcome: LatencyOutcomeSuccess, At: time.Now(), FirstContentMs: []int64{10000, 50}[i]})
		}
	}
	plan := r.BuildPlanWithOptions(p, BuildPlanOptions{})
	if plan.SelectedChannelUID != "ch_fast" {
		t.Fatalf("preview selected %s", plan.SelectedChannelUID)
	}
}
