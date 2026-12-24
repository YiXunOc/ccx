package autopilot

import (
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

func newModelPreviewStore(t *testing.T, profiles ...ModelProfile) *ModelProfileStore {
	t.Helper()
	store := &ModelProfileStore{
		cache:     make(map[string]*ModelProfile),
		dirtyKeys: make(map[string]struct{}),
	}
	for i := range profiles {
		profile := profiles[i]
		if err := store.Upsert(&profile); err != nil {
			t.Fatalf("ModelProfileStore.Upsert() error = %v", err)
		}
	}
	return store
}

func modelPreviewConfig(mode string) config.Config {
	return config.Config{
		Upstream: []config.UpstreamConfig{{
			Name:            "glm-auto",
			ChannelUID:      "ch_glm_auto",
			BaseURL:         "https://glm.example.com",
			APIKeys:         []string{"sk-glm"},
			Status:          "active",
			AutoManaged:     true,
			SupportedModels: []string{"glm-5.2"},
		}},
		AutopilotRouting: config.AutopilotRoutingConfig{
			RoutingMode: mode,
			ModelMapping: config.ModelMappingRoutingConfig{
				AutoResolve:            true,
				CapabilityFloorEnabled: true,
			},
		},
	}
}

func glmPreviewProfile() ModelProfile {
	return ModelProfile{
		ChannelUID: "ch_glm_auto", ChannelKind: "messages", MetricsKey: "metrics_glm",
		ModelID: "glm-5.2", ModelFamily: ModelFamilyGLM, QualityTier: QualityTierHigh,
		ContextTokens: 1_048_576, SupportsToolCalls: true, SupportsReasoning: true,
		ProbeSuccess: true,
	}
}

func TestBuildPlanAutoManagedWithNoExplicitRulesKeepsOriginal(t *testing.T) {
	cfg := modelPreviewConfig("shadow")
	cfg.Upstream[0].SupportedModels = nil
	cfgManager, cleanup := createTestConfigManager(t, cfg)
	defer cleanup()
	store := newModelPreviewStore(t, glmPreviewProfile())
	resolver := NewModelResolver(store, cfgManager)
	router := NewSmartRouter(nil, nil, nil, cfgManager)
	router.SetModelResolver(resolver)

	profile := BuildRequestProfile(RequestProfileFeatures{
		Model: "claude-sonnet-5", ChannelKind: "messages", Operation: "completion",
		EstTokens: 20_000, ToolUseNeed: true, ReasoningNeed: true,
	})
	plan := router.BuildPlan(&profile)
	if len(plan.Candidates) != 1 {
		t.Fatalf("candidate count = %d, want 1: %+v", len(plan.Candidates), plan.Candidates)
	}
	candidate := plan.Candidates[0]
	if candidate.ActualModel != profile.Model || candidate.MappedModel != "" || candidate.MappingSource != "" || plan.SelectedModel != profile.Model {
		t.Fatalf("unrestricted route must carry the original model: %+v", candidate)
	}
}

func TestBuildPlanPremiumBenchmarkTieBreak(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{Name: "gpt54-channel", ChannelUID: "ch_gpt54", BaseURL: "https://example.com", APIKeys: []string{"sk-54"}, Status: "active"},
			{Name: "gpt56sol-channel", ChannelUID: "ch_gpt56sol", BaseURL: "https://example.com", APIKeys: []string{"sk-56"}, Status: "active"},
		},
		AutopilotRouting: config.AutopilotRoutingConfig{RoutingMode: "shadow"},
	}
	cfgManager, cleanup := createTestConfigManager(t, cfg)
	defer cleanup()
	router := NewSmartRouter(nil, nil, nil, cfgManager)

	profile := BuildRequestProfile(RequestProfileFeatures{Model: "claude-fable-5", ChannelKind: "messages", Operation: "completion", EstTokens: 20_000})
	entries := []channelScoreEntry{
		router.buildChannelEntry(scheduler.ChannelInfo{Index: 0, Name: "gpt54-channel"}, &cfg.Upstream[0], "messages", "gpt-5.4", nil),
		router.buildChannelEntry(scheduler.ChannelInfo{Index: 1, Name: "gpt56sol-channel"}, &cfg.Upstream[1], "messages", "gpt-5.6-sol", nil),
	}
	ctx := ScoringContext{TaskClass: profile.TaskClass, TaskDomain: profile.TaskDomain, TargetQualityTier: requestQualityTarget(&profile), QualityBenefitCap: requestQualityBenefitCap(&profile), Weights: DefaultTaskWeights()[profile.TaskClass]}
	applyDomainStrength(&entries[0], ctx.TaskDomain)
	applyDomainStrength(&entries[1], ctx.TaskDomain)
	scored54 := ScoreCandidate(entries[0].ScoringCandidate, ctx)
	scored56 := ScoreCandidate(entries[1].ScoringCandidate, ctx)
	if scored56.Score <= scored54.Score {
		t.Fatalf("premium benchmark tie-break should prefer gpt-5.6-sol over gpt-5.4: sol=%f 54=%f", scored56.Score, scored54.Score)
	}
}

func TestBuildPlanPreviewsManualMapping(t *testing.T) {
	cfg := modelPreviewConfig("shadow")
	cfg.Upstream[0].SupportedModels = []string{"claude-sonnet-5"}
	cfg.Upstream[0].ModelMapping = map[string]string{"claude-sonnet-5": "glm-5.2"}
	cfgManager, cleanup := createTestConfigManager(t, cfg)
	defer cleanup()
	store := newModelPreviewStore(t, glmPreviewProfile())
	resolver := NewModelResolver(store, cfgManager)
	router := NewSmartRouter(nil, nil, nil, cfgManager)
	router.SetModelResolver(resolver)

	profile := BuildRequestProfile(RequestProfileFeatures{
		Model: "claude-sonnet-5", ChannelKind: "messages", Operation: "completion",
		EstTokens: 20_000, ToolUseNeed: true, ReasoningNeed: true,
	})
	plan := router.BuildPlan(&profile)
	if len(plan.Candidates) != 1 {
		t.Fatalf("candidate count = %d, want 1: %+v", len(plan.Candidates), plan.Candidates)
	}
	candidate := plan.Candidates[0]
	if candidate.ChannelUID != "ch_glm_auto" || candidate.MappedModel != "glm-5.2" {
		t.Fatalf("candidate = %+v, want ch_glm_auto mapped to glm-5.2", candidate)
	}
	if candidate.MappingSource != "manual_mapping" || candidate.MappingReason == "" {
		t.Fatalf("mapping metadata = %q/%q", candidate.MappingSource, candidate.MappingReason)
	}
	if plan.SelectedChannelUID != "ch_glm_auto" || plan.SelectedModel != "glm-5.2" {
		t.Fatalf("selection = %q/%q, want ch_glm_auto/glm-5.2",
			plan.SelectedChannelUID, plan.SelectedModel)
	}
}

func TestBuildPlanDoesNotReviveUnsupportedModel(t *testing.T) {
	cfgManager, cleanup := createTestConfigManager(t, modelPreviewConfig("shadow"))
	defer cleanup()
	profile := glmPreviewProfile()
	profile.SupportsToolCalls = false
	profile.ToolCallSupport = CapabilitySupportUnsupported
	store := newModelPreviewStore(t, profile)
	router := NewSmartRouter(nil, nil, nil, cfgManager)
	router.SetModelResolver(NewModelResolver(store, cfgManager))

	requestProfile := BuildRequestProfile(RequestProfileFeatures{
		Model: "claude-sonnet-5", ChannelKind: "messages", Operation: "completion",
		EstTokens: 20_000, ToolUseNeed: true,
	})
	plan := router.BuildPlan(&requestProfile)
	if len(plan.Candidates) != 0 {
		t.Fatalf("unsupported model candidates = %+v, want none", plan.Candidates)
	}
}

func TestSmartRouterUsesManuallyMappedModelForHardConstraints(t *testing.T) {
	cfgWithMapping := modelPreviewConfig("auto")
	cfgWithMapping.Upstream[0].SupportedModels = []string{"claude-opus-4-8"}
	cfgWithMapping.Upstream[0].ModelMapping = map[string]string{"claude-opus-4-8": "glm-5.2"}
	cfgManager, cleanup := createTestConfigManager(t, cfgWithMapping)
	defer cleanup()
	modelStore := newModelPreviewStore(t, glmPreviewProfile())
	traceStore := createTestTraceStore(t)
	profileStore := &ProfileStore{
		cache: map[string]*KeyEndpointProfile{
			"ep_glm": {
				EndpointUID:       "ep_glm",
				ChannelUID:        "ch_glm_auto",
				ChannelKind:       "messages",
				MetricsKey:        "metrics_glm",
				HealthState:       HealthStateHealthy,
				QualityTier:       QualityTierHigh,
				StabilityTier:     StabilityTierStable,
				SpeedTier:         SpeedTierNormal,
				CostTier:          CostTierNormal,
				SupportsToolCalls: false,
				SupportsReasoning: false,
			},
		},
		dirtyKeys: make(map[string]struct{}),
	}
	router := NewSmartRouter(profileStore, nil, traceStore, cfgManager)
	router.SetModelResolver(NewModelResolver(modelStore, cfgManager))

	profile := BuildRequestProfile(RequestProfileFeatures{
		Model: "claude-opus-4-8", ChannelKind: "messages", Operation: "completion",
		EstTokens: 17_906, ToolUseNeed: true, ReasoningNeed: true,
	})
	cfg := cfgManager.GetConfig()
	upstream := cfg.Upstream[0]
	resolution := router.resolveChannelModel(&profile, &upstream, cfg.UpstreamModelCapabilities)
	if !resolution.Supported || resolution.ActualModel != "glm-5.2" || resolution.MappedModel != "glm-5.2" {
		t.Fatalf("model resolution = %+v, want supported glm-5.2 mapping", resolution)
	}
	if resolution.MappingSource != "manual_mapping" {
		t.Fatalf("mapping metadata = %q/%q, want manual_mapping",
			resolution.MappingSource, resolution.MappingReason)
	}

	filter := router.CandidateFilterFor(&profile)
	if filter == nil {
		t.Fatal("auto mode filter should not be nil")
	}
	channels := []scheduler.ChannelInfo{{Index: 0, Name: upstream.Name, Status: "active"}}
	result, err := filter(
		channels,
		func(scheduler.ChannelInfo) *config.UpstreamConfig { return &upstream },
		func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true },
	)
	if err != nil {
		t.Fatalf("CandidateFilterFor() error = %v", err)
	}
	if len(result) != 1 || result[0].Index != 0 {
		t.Fatalf("filtered channels = %+v, want GLM channel retained", result)
	}

	traces := traceStore.ListRecent(1)
	if len(traces) != 1 || len(traces[0].Candidates) != 1 {
		t.Fatalf("routing traces = %+v, want one candidate", traces)
	}
	candidate := traces[0].Candidates[0]
	if !candidate.Selected {
		t.Fatalf("candidate filtered unexpectedly: %+v", candidate.FilterReasons)
	}
	if containsString(candidate.FilterReasons, "工具调用能力不满足") {
		t.Fatalf("mapped GLM capability was evaluated as original Opus: %+v", candidate.FilterReasons)
	}
}

func TestBuildPlanAutoManagedEmptyModelsKeepsOriginal(t *testing.T) {
	cfg := modelPreviewConfig("assist")
	cfg.Upstream[0].SupportedModels = nil
	cfgManager, cleanup := createTestConfigManager(t, cfg)
	defer cleanup()
	resolver := NewModelResolver(newModelPreviewStore(t, glmPreviewProfile()), cfgManager)
	router := NewSmartRouter(nil, nil, nil, cfgManager)
	router.SetModelResolver(resolver)

	for _, model := range []string{"claude-sonnet-5", "DeepSeek-Chat", "unknown-vendor-model"} {
		profile := BuildRequestProfile(RequestProfileFeatures{Model: model, ChannelKind: "messages", Operation: "completion", EstTokens: 2000})
		plan := router.BuildPlan(&profile)
		if len(plan.Candidates) != 1 || plan.SelectedModel != model || plan.Candidates[0].ActualModel != model || plan.Candidates[0].MappedModel != "" {
			t.Fatalf("原值透传失败: model=%q candidates=%+v", model, plan.Candidates)
		}
	}
}

func TestResolveModelSupportAutoManagedEmptyModelsUsesProfilePolicy(t *testing.T) {
	cfg := modelPreviewConfig("assist")
	cfg.Upstream[0].SupportedModels = nil
	cfgManager, cleanup := createTestConfigManager(t, cfg)
	defer cleanup()
	chatProfile := glmPreviewProfile()
	chatProfile.ChannelKind = "chat"
	resolver := NewModelResolver(newModelPreviewStore(t, glmPreviewProfile(), chatProfile), cfgManager)
	manager := &Manager{cfgManager: cfgManager, modelResolver: resolver}
	upstream := cfgManager.GetConfig().Upstream[0]

	for _, kind := range []string{"messages", "chat"} {
		supported, actual, source, reason := manager.ResolveModelSupport(kind, &upstream, "GLM-5.2")
		if !supported || actual != "GLM-5.2" || source != "model_profile_exact" {
			t.Fatalf("%s exact support = %v/%q/%q/%q", kind, supported, actual, source, reason)
		}
		supported, actual, source, reason = manager.ResolveModelSupport(kind, &upstream, "claude-sonnet-5")
		if supported || actual != "" || source != scheduler.ModelSupportSourceAuthoritativeDeny || reason != "exact_model_required" {
			t.Fatalf("%s substitute = %v/%q/%q/%q", kind, supported, actual, source, reason)
		}
	}
}

func TestResolveModelSupportKillSwitchFallsBackToExplainModelSupport(t *testing.T) {
	cfg := modelPreviewConfig("auto")
	cfg.AutopilotRouting.KillSwitch = true
	cfg.Upstream[0].SupportedModels = nil
	cfgManager, cleanup := createTestConfigManager(t, cfg)
	defer cleanup()
	resolver := NewModelResolver(newModelPreviewStore(t, glmPreviewProfile()), cfgManager)
	manager := &Manager{cfgManager: cfgManager, modelResolver: resolver}
	upstream := cfgManager.GetConfig().Upstream[0]

	supported, mapped, source, _ := manager.ResolveModelSupport("messages", &upstream, "claude-sonnet-5")
	if !supported || mapped != "" || source != "explain" {
		t.Fatalf("Kill Switch 下应回退 ExplainModelSupport，got supported=%v mapped=%q source=%q", supported, mapped, source)
	}
}

func TestResolveModelSupportWithFloorFallsBackBelowQualityTarget(t *testing.T) {
	cfg := modelPreviewConfig("assist")
	cfg.Upstream[0].SupportedModels = nil
	cfgManager, cleanup := createTestConfigManager(t, cfg)
	defer cleanup()
	resolver := NewModelResolver(newModelPreviewStore(t, glmPreviewProfile()), cfgManager)
	manager := &Manager{cfgManager: cfgManager, modelResolver: resolver}
	upstream := cfgManager.GetConfig().Upstream[0]

	supported, mapped, source, reason := manager.ResolveModelSupportWithFloor(
		"messages",
		&upstream,
		"glm-5.2",
		CapabilityFloor{MinQualityTier: QualityTierPremium},
	)
	if !supported || mapped != "glm-5.2" || source != "auto_resolve" || !strings.HasPrefix(reason, "quality_fallback:") {
		t.Fatalf("premium floor support = %v mapped=%q source=%q reason=%q",
			supported, mapped, source, reason)
	}
}

func TestResolveModelSupportWithFloorRejectsMissingHardCapability(t *testing.T) {
	cfg := modelPreviewConfig("assist")
	cfg.Upstream[0].SupportedModels = nil
	cfgManager, cleanup := createTestConfigManager(t, cfg)
	defer cleanup()
	profile := glmPreviewProfile()
	profile.SupportsToolCalls = false
	profile.ToolCallSupport = CapabilitySupportUnsupported
	resolver := NewModelResolver(newModelPreviewStore(t, profile), cfgManager)
	manager := &Manager{cfgManager: cfgManager, modelResolver: resolver}
	upstream := cfgManager.GetConfig().Upstream[0]

	supported, mapped, source, reason := manager.ResolveModelSupportWithFloor(
		"messages",
		&upstream,
		"glm-5.2",
		CapabilityFloor{MinQualityTier: QualityTierPremium, NeedsToolCalls: true},
	)
	if supported || mapped != "" || source != scheduler.ModelSupportSourceAuthoritativeDeny || reason != "no_capable_model" {
		t.Fatalf("hard capability support = %v mapped=%q source=%q reason=%q",
			supported, mapped, source, reason)
	}
}

func TestResolveModelSupportWithFloorRefreshesLegacyKimiK3Profile(t *testing.T) {
	cfg := modelPreviewConfig("auto")
	cfg.Upstream[0].Name = "kimi-auto"
	cfg.Upstream[0].ChannelUID = "ch_kimi_auto"
	cfg.Upstream[0].ProviderID = "kimi"
	cfg.Upstream[0].ServiceType = "claude"
	cfg.Upstream[0].SupportedModels = nil
	cfgManager, cleanup := createTestConfigManager(t, cfg)
	defer cleanup()

	legacyProfile := ModelProfile{
		ChannelUID: "ch_kimi_auto", ChannelKind: "messages", MetricsKey: "metrics_kimi",
		ModelID: "k3", ModelFamily: ModelFamilyUnknown, QualityTier: QualityTierLow,
		ProbeSuccess: true, Source: "auto_discovery",
	}
	store := newModelPreviewStore(t, legacyProfile)
	resolver := NewModelResolver(store, cfgManager)
	manager := &Manager{cfgManager: cfgManager, modelResolver: resolver}
	upstream := cfgManager.GetConfig().Upstream[0]

	supported, mapped, source, reason := manager.ResolveModelSupportWithFloor(
		"messages",
		&upstream,
		"k3",
		CapabilityFloor{
			MinQualityTier: QualityTierPremium,
			NeedsReasoning: true,
			NeedsToolCalls: true,
		},
	)
	if !supported || mapped != "k3" || source != "model_profile_exact" || reason == "" {
		t.Fatalf("Kimi K3 support = %v mapped=%q source=%q reason=%q",
			supported, mapped, source, reason)
	}
}

func TestResolveModelSupportDoesNotOverrideExplicitModelRules(t *testing.T) {
	cfgManager, cleanup := createTestConfigManager(t, modelPreviewConfig("shadow"))
	defer cleanup()
	resolver := NewModelResolver(newModelPreviewStore(t, glmPreviewProfile()), cfgManager)
	manager := &Manager{cfgManager: cfgManager, modelResolver: resolver}
	upstream := cfgManager.GetConfig().Upstream[0]

	supported, mapped, source, reason := manager.ResolveModelSupport("messages", &upstream, "claude-sonnet-5")
	if supported || mapped != "" || source != "explain" || reason == "" {
		t.Fatalf("Autopilot support = %v mapped=%q source=%q reason=%q", supported, mapped, source, reason)
	}
}

func TestWireSmartRouterInjectsDryRunModelResolver(t *testing.T) {
	resolver := &ModelResolver{}
	router := &SmartRouter{}
	manager := &Manager{smartRouter: router, modelResolver: resolver}
	manager.WireSmartRouter()
	if router.modelResolver != resolver {
		t.Fatal("WireSmartRouter() did not inject ModelResolver")
	}
}
