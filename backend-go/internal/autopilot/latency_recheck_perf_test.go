package autopilot

import (
	"fmt"
	"io"
	"log"
	"slices"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/routingref"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

func TestLatencyRoutingPinsUseDecisionSnapshot(t *testing.T) {
	cfg := makeRoutingConfig(true, true, map[string][]string{"worker": {"high"}})
	cfg.AutopilotRouting.ReasoningEffort.RespectClientThinking = true
	manager, cleanup := createTestConfigManagerForResolver(t, cfg)
	defer cleanup()
	r := NewSmartRouter(nil, nil, nil, manager)
	p := &RequestProfile{Model: "sample-model", ChannelKind: "responses", Operation: "completion", TaskClass: TaskClassWorker, EstTokens: 100, Streaming: true, ClientEffortExplicit: true, ClientEffort: EffortOff, IntentEffortPin: &IntentEffortPin{Set: true, Effort: EffortXhigh}}
	u := config.UpstreamConfig{ChannelUID: "route", BaseURL: "https://a.invalid", ServiceType: "responses", APIKeys: []string{"fixture-a"}}
	ch := []scheduler.ChannelInfo{{Route: scheduler.ChannelRouteRef{Kind: "responses", ChannelUID: "route"}}}
	reloaded := false
	lookup := func(scheduler.ChannelInfo) *config.UpstreamConfig {
		if !reloaded {
			reloaded = true
			cfg.AutopilotRouting.ReasoningEffort.RespectClientThinking = false
			manager.ReloadFromMemory(&cfg)
		}
		return &u
	}
	for _, want := range []string{"off", "xhigh"} {
		out, err := r.executeFilter(ch, lookup, func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true }, p, DefaultTaskWeights()[TaskClassWorker], nil, RoutingModeAuto, nil, nil, nil, nil)
		if err != nil || len(out) != 1 || out[0].PinnedEffort != want {
			t.Fatalf("expected decision effort %q: out=%v err=%v", want, out, err)
		}
	}
}

func TestLatencyRecheckDecisionBindingCache(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfgs []config.APIKeyConfig
		want bool
		url  string
	}{
		{"bound", []config.APIKeyConfig{{Key: "sk-1", KeyUID: "uid-1", BaseURL: "https://bound.example.com"}}, true, "https://bound.example.com"},
		{"unbound", nil, true, "https://default.example.com"},
		{"unknown-url", []config.APIKeyConfig{{Key: "sk-1", KeyUID: "uid-1", BaseURL: "https://absent.example.com"}}, false, ""},
		{"later-policy-veto", []config.APIKeyConfig{{Key: "sk-1", KeyUID: "uid-1", BaseURL: "https://bound.example.com"}, {Key: "sk-1", GroupMultiplier: new(float64)}}, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := &config.UpstreamConfig{ServiceType: "responses", BaseURL: "https://default.example.com", BaseURLs: []string{"https://default.example.com", "https://bound.example.com"}, APIKeys: []string{"sk-1"}, APIKeyConfigs: tc.cfgs}
			identity := "kh_" + KeyHashFromAPIKey("sk-1")
			if tc.name == "bound" || tc.name == "unknown-url" {
				identity = "uid-1"
			}
			cache := newLatencyRecheckDecisionCache()
			first, ok := cache.resolve(u, routingref.RouteRef{ChannelUID: "route", Kind: "responses"}.Key(), identity)
			if ok != tc.want || ok && (first.key != "sk-1" || first.baseURL != tc.url || first.keyHash != KeyHashFromAPIKey("sk-1")) {
				t.Fatalf("first lookup: %+v, %v", first, ok)
			}
			second, again := cache.resolve(u, routingref.RouteRef{ChannelUID: "route", Kind: "responses"}.Key(), identity)
			if again != ok || second != first {
				t.Fatalf("repeated lookup changed: %+v %v", second, again)
			}
			// A new decision cannot reuse stale bindings after a config change.
			u.APIKeys = nil
			if _, exists := newLatencyRecheckDecisionCache().resolve(u, routingref.RouteRef{ChannelUID: "route", Kind: "responses"}.Key(), identity); exists {
				t.Fatal("new decision retained removed key")
			}
		})
	}
}

func TestLatencyRecheckDecisionCacheKeepsEndpointAndIdentityDistinct(t *testing.T) {
	u := &config.UpstreamConfig{ServiceType: "responses", BaseURL: "https://a.example.com", BaseURLs: []string{"https://a.example.com", "https://b.example.com"}, APIKeys: []string{"sk-a", "sk-b"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "sk-a", BaseURL: "https://a.example.com"}, {Key: "sk-b", BaseURL: "https://b.example.com"}}}
	cache := newLatencyRecheckDecisionCache()
	for _, tc := range []struct{ key, url string }{{"sk-a", "https://a.example.com"}, {"sk-b", "https://b.example.com"}} {
		binding, ok := cache.resolve(u, routingref.RouteRef{ChannelUID: "route", Kind: "responses"}.Key(), "kh_"+KeyHashFromAPIKey(tc.key))
		if !ok || binding.key != tc.key || binding.baseURL != tc.url {
			t.Fatalf("key %s: %+v %v", tc.key, binding, ok)
		}
		if GenerateEndpointUID("route", binding.baseURL, binding.keyHash) == GenerateEndpointUID("route", "https://other.example.com", binding.keyHash) {
			t.Fatal("endpoint pin must still be checked against the candidate row")
		}
	}
}

func TestLatencyRecheckCacheUsesPhysicalRouteWhenUpstreamCopiesDiffer(t *testing.T) {
	u := &config.UpstreamConfig{ServiceType: "responses", BaseURL: "https://a.example.com", APIKeys: []string{"sk-a"}}
	copyOfRoute := *u
	copyOfRoute.APIKeyConfigs = []config.APIKeyConfig{{Key: "sk-a", GroupMultiplier: new(float64)}}
	cache := newLatencyRecheckDecisionCache()
	identity := "kh_" + KeyHashFromAPIKey("sk-a")
	if _, ok := cache.resolve(u, routingref.RouteRef{ChannelUID: "route-a", Kind: "responses"}.Key(), identity); !ok {
		t.Fatal("original route missing")
	}
	if _, ok := cache.resolve(&copyOfRoute, routingref.RouteRef{ChannelUID: "route-a", Kind: "responses"}.Key(), identity); !ok {
		t.Fatal("same physical route must reuse binding even if upstreamFor returns a copy")
	}
	if _, ok := cache.resolve(&copyOfRoute, routingref.RouteRef{ChannelUID: "route-b", Kind: "responses"}.Key(), identity); ok {
		t.Fatal("different physical route inherited another route's eligibility")
	}
}

func TestLatencyRecheckCacheDoesNotRescanDistinctIdentities(t *testing.T) {
	u := &config.UpstreamConfig{ServiceType: "responses", BaseURL: "https://a.example.com", APIKeys: []string{"sk-a", "sk-b"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "sk-a", KeyUID: "uid-a"}, {Key: "sk-b", KeyUID: "uid-b"}}}
	cache := newLatencyRecheckDecisionCache()
	route := routingref.RouteRef{Kind: "responses", ChannelUID: "route"}.Key()
	if first, ok := cache.resolve(u, route, "uid-a"); !ok || first.key != "sk-a" {
		t.Fatalf("first identity: %+v %v", first, ok)
	}
	if second, ok := cache.resolve(u, route, "uid-b"); !ok || second.key != "sk-b" {
		t.Fatalf("second identity: %+v %v", second, ok)
	}
	if len(cache.keys) != 1 || len(cache.urls) != 1 || len(cache.configs) != 1 {
		t.Fatalf("expected one snapshot per route: keys=%d urls=%d configs=%d", len(cache.keys), len(cache.urls), len(cache.configs))
	}
}

func TestLatencyRecheckCacheMatchesLegacyBindingEdgeCases(t *testing.T) {
	for _, tc := range []struct {
		name     string
		u        config.UpstreamConfig
		identity string
	}{
		{"whitespace-config", config.UpstreamConfig{ServiceType: "responses", BaseURL: "https://a.example.com", BaseURLs: []string{"https://a.example.com", "https://b.example.com"}, APIKeys: []string{"sk-a"}, APIKeyConfigs: []config.APIKeyConfig{{Key: " sk-a ", KeyUID: "uid-a", BaseURL: "https://b.example.com"}}}, "uid-a"},
		{"duplicate-binding", config.UpstreamConfig{ServiceType: "responses", BaseURL: "https://a.example.com", BaseURLs: []string{"https://a.example.com", "https://b.example.com"}, APIKeys: []string{"sk-a"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "sk-a", BaseURL: "https://b.example.com"}, {Key: "sk-a", KeyUID: "uid-a"}}}, "uid-a"},
		{"unknown-identity", config.UpstreamConfig{ServiceType: "responses", BaseURL: "https://a.example.com", APIKeys: []string{"sk-a"}}, "uid-unknown"},
		{"uid-first-hash-collision", config.UpstreamConfig{ServiceType: "responses", BaseURL: "https://a.example.com", APIKeys: []string{"sk-a", "sk-b"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "sk-a", KeyUID: "kh_" + KeyHashFromAPIKey("sk-b")}}}, "kh_" + KeyHashFromAPIKey("sk-b")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, url, valid := legacyLatencyRecheckBinding(&tc.u, tc.identity)
			binding, ok := newLatencyRecheckDecisionCache().resolve(&tc.u, routingref.RouteRef{ChannelUID: "route", Kind: "responses"}.Key(), tc.identity)
			if valid != ok || valid && (key != binding.key || url != binding.baseURL) {
				t.Fatalf("legacy=(%q %q %v), cached=(%+v %v)", key, url, valid, binding, ok)
			}
		})
	}
}

func TestLatencyRecheckCacheMatchesLegacyAllKeyIdentities(t *testing.T) {
	for count := 1; count <= 8; count++ {
		u := config.UpstreamConfig{ServiceType: "responses", BaseURL: "https://a.example.com", BaseURLs: []string{"https://a.example.com", "https://b.example.com"}}
		for i := 0; i < count; i++ {
			key := fmt.Sprintf("sk-%d", i)
			u.APIKeys = append(u.APIKeys, key)
			cfg := config.APIKeyConfig{Key: key, KeyUID: fmt.Sprintf("uid-%d", i)}
			if i%2 == 0 {
				cfg.BaseURL = "https://b.example.com"
			}
			if i%3 == 0 {
				cfg.ConsumptionPolicy = config.KeyConsumptionOpportunistic
			}
			u.APIKeyConfigs = append(u.APIKeyConfigs, cfg)
		}
		cache := newLatencyRecheckDecisionCache()
		for i, key := range u.APIKeys {
			for _, identity := range []string{fmt.Sprintf("uid-%d", i), "kh_" + KeyHashFromAPIKey(key), " " + fmt.Sprintf("uid-%d", i) + " "} {
				legacyKey, legacyURL, legacyOK := legacyLatencyRecheckBinding(&u, identity)
				got, ok := cache.resolve(&u, routingref.RouteRef{ChannelUID: "route", Kind: "responses"}.Key(), identity)
				if legacyOK != ok || ok && (legacyKey != got.key || legacyURL != got.baseURL) {
					t.Fatalf("n=%d identity=%q legacy=(%q %q %v) cached=(%+v %v)", count, identity, legacyKey, legacyURL, legacyOK, got, ok)
				}
			}
		}
	}
}

func TestLatencyRecheckCandidateStillRequiresExactEndpointAndVerifiedProfile(t *testing.T) {
	const model = "candidate-proof-model"
	store, err := NewModelProfileStoreWithDB(newTestDB(t))
	if err != nil {
		t.Fatal(err)
	}
	r := NewSmartRouter(nil, nil, nil, nil)
	r.SetModelProfileStore(store)
	multiplier, price := 1.0, 2.0
	u := &config.UpstreamConfig{ChannelUID: "route", ServiceType: "responses", BaseURL: "https://a.example.com", BaseURLs: []string{"https://a.example.com", "https://b.example.com"}, APIKeys: []string{"sk-a"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "sk-a", BaseURL: "https://b.example.com"}}, CostMultiplier: &multiplier}
	keyHash := KeyHashFromAPIKey("sk-a")
	endpoint := GenerateEndpointUID("route", "https://b.example.com", keyHash)
	entry := channelScoreEntry{ChannelUID: "route", ModelID: model, Route: scheduler.ChannelRouteRef{Kind: "responses", ChannelUID: "route"}, KeyHash: keyHash, EndpointUID: endpoint}
	ch := scheduler.ChannelInfo{PinnedKeyIdentity: "kh_" + keyHash}
	p := &RequestProfile{Model: model, ChannelKind: "responses", Operation: "completion", TaskClass: TaskClassWorker, Streaming: true, EstTokens: 100}
	caps := map[string]config.UpstreamModelCapability{model: {Pricing: &config.ModelPricing{Unit: "per_1m_tokens_usd", Currency: "USD", InputCacheMissPrice: &price, OutputPrice: &price}}}
	cfg := config.AutopilotRoutingConfig{}
	lookup := func(ep string) *scheduler.LatencyRecheckCandidate {
		entry.EndpointUID = ep
		return r.latencyRecheckCandidate(p, ch, entry, u, caps, time.Now(), cfg, newLatencyRecheckDecisionCache())
	}
	if got := lookup(endpoint); got != nil {
		t.Fatalf("unverified profile admitted: %+v", got)
	}
	if err := store.Upsert(&ModelProfile{ChannelUID: "route", ChannelKind: "responses", MetricsKey: metrics.GenerateMetricsIdentityKey("https://b.example.com", "sk-a", "responses"), ModelID: model, ProbeSuccess: true, Source: "capability_test"}); err != nil {
		t.Fatal(err)
	}
	if got := lookup(GenerateEndpointUID("route", "https://a.example.com", keyHash)); got != nil {
		t.Fatalf("wrong endpoint admitted: %+v", got)
	}
	if got := lookup(endpoint); got == nil || got.EndpointUID != endpoint || got.KeyHash != keyHash || got.Model != model {
		t.Fatalf("verified exact route rejected: %+v", got)
	}
}

// Baseline reproduces the old per-row lookup path without modifying production files.
func legacyLatencyRecheckBinding(u *config.UpstreamConfig, identity string) (string, string, bool) {
	key := ResolvePinnedAPIKey(u, identity)
	url := latencyBaseURL(u, key)
	if key == "" || !slices.Contains(u.GetAllBaseURLs(), url) {
		return "", "", false
	}
	for _, cfg := range u.APIKeyConfigs {
		if cfg.Key == key && (cfg.GroupMultiplier != nil || cfg.SourceSubscriptionUID != "" || cfg.ConsumptionPolicy == config.KeyConsumptionOpportunistic) {
			return "", "", false
		}
	}
	return key, url, true
}

var latencyRecheckBenchResult bool

func BenchmarkLatencyRecheckBinding(b *testing.B) {
	for _, count := range []int{8, 32, 64} {
		b.Run(fmt.Sprintf("keys=%d", count), func(b *testing.B) {
			u := &config.UpstreamConfig{ServiceType: "responses", BaseURL: "https://a.example.com", BaseURLs: []string{"https://a.example.com", "https://b.example.com"}}
			for i := 0; i < count; i++ {
				key := fmt.Sprintf("sk-bench-%d", i)
				u.APIKeys = append(u.APIKeys, key)
				u.APIKeyConfigs = append(u.APIKeyConfigs, config.APIKeyConfig{Key: key, BaseURL: "https://b.example.com"})
			}
			identity := "kh_" + KeyHashFromAPIKey(u.APIKeys[count-1])
			endpoint := GenerateEndpointUID("route", "https://b.example.com", KeyHashFromAPIKey(u.APIKeys[count-1]))
			for _, mode := range []string{"baseline", "cached"} {
				b.Run(mode, func(b *testing.B) {
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						cache := newLatencyRecheckDecisionCache()
						for row := 0; row < 4; row++ {
							if mode == "baseline" {
								key, url, valid := legacyLatencyRecheckBinding(u, identity)
								latencyRecheckBenchResult = valid && GenerateEndpointUID("route", url, KeyHashFromAPIKey(key)) == endpoint
							} else {
								binding, valid := cache.resolve(u, routingref.RouteRef{ChannelUID: "route", Kind: "responses"}.Key(), identity)
								latencyRecheckBenchResult = valid && GenerateEndpointUID("route", binding.baseURL, binding.keyHash) == endpoint
							}
						}
					}
				})
			}
		})
	}
}

func BenchmarkLatencyRecheckUnsampledDecision(b *testing.B) {
	originalLog := log.Writer()
	log.SetOutput(io.Discard)
	defer log.SetOutput(originalLog)
	r := NewSmartRouter(nil, nil, nil, nil)
	p := &RequestProfile{Model: "sample-model", ChannelKind: "responses", Operation: "completion", TaskClass: TaskClassWorker, EstTokens: 100, Streaming: true, LatencyTrialSampled: false}
	u := config.UpstreamConfig{ChannelUID: "route", BaseURL: "https://a.example.com", ServiceType: "responses", APIKeys: []string{"sk-1"}}
	ch := []scheduler.ChannelInfo{{Index: 0, Route: scheduler.ChannelRouteRef{Kind: "responses", Index: 0, ChannelUID: "route"}}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, err := r.executeFilter(ch, func(scheduler.ChannelInfo) *config.UpstreamConfig { return &u }, func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true }, p, DefaultTaskWeights()[TaskClassWorker], nil, RoutingModeAuto, nil, nil, nil, nil)
		if err != nil {
			b.Fatal(err)
		}
	}
}
