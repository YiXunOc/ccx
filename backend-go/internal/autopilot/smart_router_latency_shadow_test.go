package autopilot

import (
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
