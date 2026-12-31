package autopilot

import (
	"fmt"
	"io"
	"log"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

func TestRoutingQualityReadScopeAndSnapshot(t *testing.T) {
	now := time.Unix(2000000, 0)
	p := ModelProfile{ChannelUID: "route", ChannelKind: "responses", MetricsKey: "binding", ModelID: "MODEL", ProviderQualitySource: "user_feedback", ProviderQualityScore: .8, ProviderQualityConfidence: .7, LastProbeAt: now.Add(-8 * 24 * time.Hour)}
	other := p
	other.ChannelKind, other.ProviderQualityScore = "chat", .2
	s := &ModelProfileStore{cache: map[string]*ModelProfile{modelProfileKey(&p): &p, modelProfileKey(&other): &other}}
	r := routingQualityReader{profiles: s}
	if r.exactProfile("route", "responses", "binding", "model", now, true).known {
		t.Fatal("global ranking used expired quality")
	}
	if q := r.exactProfile("route", "responses", "binding", "model", now, false); !q.known || q.score != .8 || q.confidence != .7 {
		t.Fatalf("legacy binding evidence changed: %+v", q)
	}
	if q := r.bindingProfile("route", "responses", "binding", "model"); !q.known || q.score != .8 {
		t.Fatalf("attempt binding lost case-insensitive active evidence: %+v", q)
	}
	s.ReplaceActiveBindings(map[string]struct{}{modelProfileBindingKey("route", "chat", "binding"): {}})
	if r.bindingProfile("route", "responses", "binding", "model").known {
		t.Fatal("attempt boundary did not recheck active inventory")
	}
	if !r.exactProfile("route", "responses", "binding", "model", now, false).known {
		t.Fatal("decision did not retain its profile snapshot")
	}
	fresh := routingQualityReader{profiles: s}
	if fresh.exactProfile("route", "responses", "binding", "model", now, false).known {
		t.Fatal("fresh decision used inactive binding")
	}
}

func BenchmarkRoutingQualitySelection(b *testing.B) {
	original := log.Writer()
	log.SetOutput(io.Discard)
	defer log.SetOutput(original)
	for _, n := range []int{8, 32, 64} {
		for _, mode := range []CostPreferenceMode{CostPrefCostFirst, CostPrefBalanced, ""} {
			name := string(mode)
			if name == "" {
				name = "ordinary"
			}
			b.Run(fmt.Sprintf("%d/%s", n, name), func(b *testing.B) {
				r := NewSmartRouter(nil, nil, nil, nil)
				r.modelProfileStore = &ModelProfileStore{cache: make(map[string]*ModelProfile)}
				p := &RequestProfile{Model: "quality-fixture", ChannelKind: "responses", Operation: "completion", TaskClass: TaskClassWorker, EstTokens: 100, Streaming: true}
				us := make([]config.UpstreamConfig, 2)
				ch := make([]scheduler.ChannelInfo, len(us))
				for i := range us {
					uid := fmt.Sprintf("route-%d", i)
					url := fmt.Sprintf("https://route-%d.invalid", i)
					us[i] = config.UpstreamConfig{ChannelUID: uid, BaseURL: url, ServiceType: "responses"}
					ch[i] = scheduler.ChannelInfo{Index: i, CollectGlobalKeys: true, Route: scheduler.ChannelRouteRef{ChannelUID: uid, Kind: "responses", Index: i}}
					for k := 0; k < n; k++ {
						key := fmt.Sprintf("fixture-%d-%d", i, k)
						price := float64(k + 1)
						us[i].APIKeys = append(us[i].APIKeys, key)
						us[i].APIKeyConfigs = append(us[i].APIKeyConfigs, config.APIKeyConfig{Key: key, RelativePrice: &price})
						for m := 0; m < 8; m++ {
							model := fmt.Sprintf("other-%d", m)
							if m == 0 {
								model = p.Model
							}
							v := &ModelProfile{ChannelUID: uid, ChannelKind: "responses", MetricsKey: computeMetricsIdentityKey(url, key, "responses"), ModelID: model, ProviderQualitySource: "user_feedback", ProviderQualityScore: .7, ProviderQualityConfidence: .7, LastProbeAt: time.Now()}
							r.modelProfileStore.cache[modelProfileKey(v)] = v
						}
					}
				}
				lookup := func(c scheduler.ChannelInfo) *config.UpstreamConfig { return &us[c.Index] }
				available := func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true }
				weights := DefaultTaskWeights()[p.TaskClass]
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						got, err := r.executeFilter(ch, lookup, available, p, weights, nil, RoutingModeAuto, nil, nil, nil, nil, mode)
						if err != nil || len(got) != len(us) || mode != "" && len(got[0].GlobalKeyCandidates) != n {
							b.Errorf("incomplete routing decision: %d, %v", len(got), err)
							return
						}
					}
				})
			})
		}
	}
}
