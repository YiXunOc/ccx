package autopilot

import (
	"context"
	"fmt"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

func TestModelIdentityResolverRetainsExactModelBeforeRanking(t *testing.T) {
	const original = "Vendor-Exact"
	exact := routingPolicyProfile("responses", "vendor-exact", ModelFamilyUnknown)
	exact.QualityTier = QualityTierLow
	profiles := []ModelProfile{exact}
	for i := range 12 {
		p := routingPolicyProfile("responses", fmt.Sprintf("other-%d", i), ModelFamilyUnknown)
		p.QualityTier = QualityTierPremium
		profiles = append(profiles, p)
	}
	resolver := newTestResolver(t, profiles)
	ranked := resolver.ResolveModelsAnyEndpointWithFloor(original, "ch_test", "responses", CapabilityFloor{}, 8)
	if len(ranked) != 1 || ranked[0].profile.ModelID != original {
		t.Fatalf("候选应仅包含低评级的请求模型，实际模型数=%d，首项=%v", len(ranked), ranked[:min(1, len(ranked))])
	}
}

func TestEndpointPolicyDoesNotRemapResolvedManualTarget(t *testing.T) {
	up := config.UpstreamConfig{ChannelUID: "ch_test", BaseURL: "https://identity.invalid", APIKeys: []string{"fixture"},
		ModelMapping: map[string]string{"A": "B", "B": "C"}}
	cm, cleanup := createTestConfigManager(t, config.Config{ResponsesUpstream: []config.UpstreamConfig{up}, AutopilotRouting: config.DefaultAutopilotRoutingConfig()})
	t.Cleanup(cleanup)
	profileB := routingPolicyProfile("responses", "B", ModelFamilyUnknown)
	profileC := routingPolicyProfile("responses", "C", ModelFamilyUnknown)
	resolver := newTestResolverWithConfig(t, []ModelProfile{profileB, profileC}, cm.GetConfig())
	deps := EndpointPolicyDeps{ModelResolver: resolver, GetRoutingCfg: cm.GetAutopilotRouting}
	endpoint := &KeyEndpointProfile{ChannelUID: "ch_test", ChannelKind: "responses", MetricsKey: "metrics_test"}
	target, reason := resolveMappedModel(endpoint, "B", &RequestProfile{Model: "B", ChannelKind: "responses"}, &deps)
	if target == nil || target.Model != "B" {
		t.Fatalf("resolved manual target chained: target=%+v reason=%s", target, reason)
	}
}

func TestModelIdentitySchedulerPinMustMatchPhysicalMapping(t *testing.T) {
	for _, tt := range []struct {
		name, supplied, target, want, source string
	}{
		{name: "unauthorized_only", supplied: "unrelated"},
		{name: "case_variant_not_authorized", supplied: "original"},
		{name: "same_model", supplied: "Original", want: "Original"},
		{name: "manual_same_protocol", supplied: "Target", target: "Target", want: "Target", source: "manual_mapping"},
		{name: "stale_pin", supplied: "OldTarget", target: "Target"},
		{name: "original_pin_does_not_override_mapping", supplied: "Original", target: "Target", want: "Target", source: "manual_mapping"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			up := &config.UpstreamConfig{ChannelUID: "ch_identity", Name: "identity"}
			if tt.target != "" {
				up.ModelMapping = map[string]string{"Original": tt.target, tt.target: "Chained"}
			}
			router := &SmartRouter{}
			var ranked []RoutingCandidate
			router.SetOnCandidatesRanked(func(_, _ string, candidates []RoutingCandidate) { ranked = candidates })
			got, err := router.executeFilter([]scheduler.ChannelInfo{{Index: 0, Name: up.Name, ActualModel: tt.supplied}},
				func(scheduler.ChannelInfo) *config.UpstreamConfig { return up },
				func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true },
				&RequestProfile{Model: "Original", ChannelKind: "responses"}, ScoringWeights{}, nil, RoutingModeAuto, nil, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tt.want == "" {
				if len(got) != 0 || len(ranked) != 0 {
					t.Fatalf("无授权的模型不应参与评分或回退: %+v", got)
				}
				return
			}
			if len(got) != 1 || got[0].ActualModel != tt.want {
				t.Fatalf("候选未回填授权模型 %q: %+v", tt.want, got)
			}
			if len(ranked) != 1 || ranked[0].ActualModel != tt.want || ranked[0].MappingSource != tt.source {
				t.Fatalf("评分与执行模型或映射来源不一致: %+v", ranked)
			}
		})
	}
}
func TestModelIdentityResolverManualMappingUsesPhysicalProtocolAndSingleHop(t *testing.T) {
	up := config.UpstreamConfig{ChannelUID: "ch_identity", ModelMapping: map[string]string{"Original": "Target", "Target": "Chained"}}
	chat := up
	chat.ModelMapping = map[string]string{"Original": "ChatTarget"}
	cm, cleanup := createTestConfigManager(t, config.Config{ResponsesUpstream: []config.UpstreamConfig{up}, ChatUpstream: []config.UpstreamConfig{chat}})
	t.Cleanup(cleanup)
	resolver := NewModelResolver(nil, cm)
	for kind, want := range map[string]string{"responses": "Target", "chat": "ChatTarget"} {
		target, ok, reason := resolver.ResolveModel("Original", up.ChannelUID, kind, "mk", CapabilityFloor{})
		if !ok || target.Model != want || reason != "manual_mapping" {
			t.Errorf("%s endpoint: got (%+v, %t, %q), want %q manual_mapping", kind, target, ok, reason, want)
		}
		target, ok, reason = resolver.ResolveModelAnyEndpoint("Original", up.ChannelUID, kind)
		if !ok || target.Model != want || reason != "manual_mapping" {
			t.Errorf("%s any endpoint: got (%+v, %t, %q), want %q manual_mapping", kind, target, ok, reason, want)
		}
	}
}

func TestModelIdentityOverflowUsesOnlyOriginalOrPhysicalMapping(t *testing.T) {
	cm, cleanup := createTestConfigManager(t, config.Config{
		ResponsesUpstream: []config.UpstreamConfig{{ChannelUID: "ch_native", Name: "native"}},
		ChatUpstream: []config.UpstreamConfig{{ChannelUID: "ch_chat", Name: "chat", ModelMapping: map[string]string{
			"Original": "ChatTarget", "ChatTarget": "Chained",
		}}},
	})
	t.Cleanup(cleanup)
	store := &ModelProfileStore{cache: map[string]*ModelProfile{}, dirtyKeys: map[string]struct{}{}}
	for kind, uid := range map[string]string{"responses": "ch_native", "chat": "ch_chat"} {
		for _, model := range []string{"original", "ChatTarget", "Chained", "Unrelated"} {
			p := routingPolicyProfile(kind, model, ModelFamilyUnknown)
			p.ChannelUID = uid
			upsertProfiles(t, store, p)
		}
	}
	m := &Manager{cfgManager: cm, modelProfileStore: store}
	got := m.OverflowRedirectCandidates(context.Background(), scheduler.ChannelKindResponses, "Original", 1000)
	if len(got) != 2 || got[0].Route.ChannelUID != "ch_native" || got[0].ActualModel != "Original" ||
		got[1].Route.ChannelUID != "ch_chat" || got[1].ActualModel != "ChatTarget" {
		t.Fatalf("溢出候选应保持原模型或物理渠道的单跳手动目标: %+v", got)
	}
}
func TestModelIdentitySmartRouterKeepsInboundAliasWithCapabilityEvidence(t *testing.T) {
	const original = "Vendor-4.8"
	up := &config.UpstreamConfig{ChannelUID: "ch_identity", Name: "identity", SupportedModels: []string{"*"}}
	capabilities := map[string]config.UpstreamModelCapability{"vendor-4-8": {ContextWindowTokens: 12345}}
	router := &SmartRouter{}
	profile := &RequestProfile{Model: original, ChannelKind: "responses"}
	resolution := router.resolveChannelModel(profile, up, capabilities)
	if !resolution.Supported || resolution.ActualModel != original || resolution.MappedModel != "" {
		t.Fatalf("能力表的拼写变体不能改写出站模型: %+v", resolution)
	}
	got, err := router.executeFilter([]scheduler.ChannelInfo{{Index: 0, Name: up.Name}},
		func(scheduler.ChannelInfo) *config.UpstreamConfig { return up },
		func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true },
		profile, ScoringWeights{}, nil, RoutingModeAuto, nil, nil, capabilities, nil)
	if err != nil || len(got) != 1 || got[0].ActualModel != original {
		t.Fatalf("评分后应回填原始模型 %q，got %+v, err=%v", original, got, err)
	}
}
