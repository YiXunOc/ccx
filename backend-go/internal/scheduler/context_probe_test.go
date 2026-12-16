package scheduler

import (
	"context"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
)

// TestFilterChannelsByContextProbeFallback 验证溢出试探层：
// 窗口不足但注册表分段阶梯可覆盖的同模型候选保留为试探候选，
// 已被实测收紧上限判死的组合不得试探，超出试探档上限的组合直接判死。
func TestFilterChannelsByContextProbeFallback(t *testing.T) {
	t.Skip("obsolete: capacity probe candidates removed; upstream owns context validation")
	cfg := config.Config{
		ResponsesUpstream: []config.UpstreamConfig{
			{
				Name: "stale-registry", Status: "active", ChannelUID: "ch_stale",
				BaseURL: "https://stale.example.com",
				APIKeys: []string{"sk-test"},
				ModelCapabilities: map[string]config.UpstreamModelCapability{
					"gpt-5.6-sol": {
						ContextWindowTokens: 272_000,
						ContextWindowTiers:  []int{272_000, 372_000, 1_050_000},
					},
				},
			},
			{
				Name: "capped", Status: "active", ChannelUID: "ch_capped",
				BaseURL: "https://capped.example.com",
				APIKeys: []string{"sk-test"},
				ModelCapabilities: map[string]config.UpstreamModelCapability{
					"gpt-5.6-sol": {ContextWindowTokens: 272_000},
				},
			},
			{
				// 渠道级覆盖为 128K 且无分段阶梯：注册表层面的 1.05M 被渠道覆盖压低，
				// 模拟"该渠道部署的窗口就是小的且不会扩容"。
				Name: "no-tiers", Status: "active", ChannelUID: "ch_notiers",
				BaseURL: "https://notiers.example.com",
				APIKeys: []string{"sk-test"},
				ModelCapabilities: map[string]config.UpstreamModelCapability{
					"gpt-5.6-sol": {ContextWindowTokens: 128_000},
				},
			},
		},
	}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	// declared 收紧注入：capped 渠道实测只吃 200K，试探必须排除。
	s.SetContextWindowResolverProvider(func(channelUID string, kind ChannelKind, actualModel string, registryWindow int) (int, int) {
		switch channelUID {
		case "ch_capped":
			return 200_000, 200_000
		default:
			return registryWindow, 0
		}
	})

	channels := []ChannelInfo{
		{Index: 0, Name: "stale-registry", Status: "active"},
		{Index: 1, Name: "capped", Status: "active"},
		{Index: 2, Name: "no-tiers", Status: "active"},
	}

	// 输入 274K：stale-registry（阶梯覆盖 1.05M）→ 试探候选；
	// capped（declared 200K 矛盾）→ 剔除；no-tiers（128K 无阶梯，274K 超试探档）→ 剔除。
	result, err := s.filterChannelsByContext(channels, ChannelKindResponses, "gpt-5.6-sol", &ContextRequirement{
		InputTokens:    274_081,
		OutputTokens:   8_192,
		RequiredTokens: 282_273,
	}, newSelectionTrace(SelectionOptions{Kind: ChannelKindResponses, Model: "gpt-5.6-sol"}))
	if err != nil {
		t.Fatalf("试探候选应避免容量错误: %v", err)
	}
	if len(result) != 1 || result[0].Name != "stale-registry" {
		t.Fatalf("试探候选 = %v, want [stale-registry]", result)
	}

	// 输入 900K：仍被 1.05M 阶梯覆盖 → 试探放行
	if _, err := s.filterChannelsByContext([]ChannelInfo{{Index: 0, Name: "stale-registry", Status: "active"}},
		ChannelKindResponses, "gpt-5.6-sol", &ContextRequirement{InputTokens: 900_000, RequiredTokens: 908_000},
		newSelectionTrace(SelectionOptions{Kind: ChannelKindResponses, Model: "gpt-5.6-sol"})); err != nil {
		t.Fatalf("阶梯覆盖内的请求应保留试探候选: %v", err)
	}

	// 输入 1.1M：超出 1.05M 试探档上限 → 全灭，返回类型化容量错误
	if _, err := s.filterChannelsByContext([]ChannelInfo{{Index: 0, Name: "stale-registry", Status: "active"}},
		ChannelKindResponses, "gpt-5.6-sol", &ContextRequirement{InputTokens: 1_100_000, RequiredTokens: 1_108_000},
		newSelectionTrace(SelectionOptions{Kind: ChannelKindResponses, Model: "gpt-5.6-sol"})); err == nil {
		t.Fatal("超出试探档上限应返回错误")
	} else if _, ok := AsContextCapacityError(err); !ok {
		t.Fatalf("应为 ContextCapacityError, got %T", err)
	}
}

// TestResolveContextWindowFallbackNilResolver 注入器缺省/异常返回时沿用注册表窗口。
func TestResolveContextWindowFallbackNilResolver(t *testing.T) {
	s, cleanup := createTestScheduler(t, config.Config{})
	defer cleanup()

	effective, declared := s.resolveContextWindow("ch_x", ChannelKindResponses, "m", 272_000)
	if effective != 272_000 || declared != 0 {
		t.Fatalf("got (%d, %d), want (272000, 0)", effective, declared)
	}

	s.SetContextWindowResolverProvider(func(string, ChannelKind, string, int) (int, int) { return 0, -5 })
	effective, declared = s.resolveContextWindow("ch_x", ChannelKindResponses, "m", 272_000)
	if effective != 272_000 || declared != 0 {
		t.Fatalf("非正返回应回退注册表并钳平 declared, got (%d, %d)", effective, declared)
	}
}

func TestOverflowRedirectCountsDistinctExecutableRoutes(t *testing.T) {
	t.Skip("obsolete: capacity overflow redirect removed")
	cfg := config.Config{ChatUpstream: []config.UpstreamConfig{
		{Name: "tiny", Status: "active", ChannelUID: "ch_tiny", BaseURL: "https://tiny.example.com", APIKeys: []string{"sk-test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{
			"client-model": {ContextWindowTokens: 128_000}, "big-a": {ContextWindowTokens: 1_000_000}, "big-b": {ContextWindowTokens: 1_000_000},
		}},
		{Name: "fallback", Status: "active", ChannelUID: "ch_fallback", BaseURL: "https://fallback.example.com", APIKeys: []string{"sk-test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{
			"client-model": {ContextWindowTokens: 128_000}, "big-c": {ContextWindowTokens: 1_000_000},
		}},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.SetOverflowCandidateProvider(func(context.Context, ChannelKind, string, int) []ChannelInfo {
		return []ChannelInfo{
			{Route: ChannelRouteRef{Kind: "chat", Index: 0, ChannelUID: "ch_tiny"}, Index: 0, Name: "tiny", Status: "active", ActualModel: "big-a", OverflowRedirect: true},
			{Route: ChannelRouteRef{Kind: "chat", Index: 0, ChannelUID: "ch_tiny"}, Index: 0, Name: "tiny", Status: "active", ActualModel: "big-b", OverflowRedirect: true, Priority: 1},
			{Route: ChannelRouteRef{Kind: "chat", Index: 1, ChannelUID: "ch_fallback"}, Index: 1, Name: "fallback", Status: "active", ActualModel: "big-c", OverflowRedirect: true, Priority: 2},
		}
	})
	req := &ContextRequirement{InputTokens: 600_000, RequiredTokens: 608_000}
	first, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindChat, Model: "client-model", ContextRequirement: req})
	if err != nil {
		t.Fatal(err)
	}
	if first.CandidateCount != 2 {
		t.Fatalf("candidate routes = %d, want two distinct physical routes", first.CandidateCount)
	}
	if first.ExecutionModel != "big-a" || first.Route.ChannelUID != "ch_tiny" {
		t.Fatalf("first selection = %+v, want best model on first route", first)
	}
	second, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{
		Kind: ChannelKindChat, Model: "client-model", ContextRequirement: req,
		FailedRoutes: map[ChannelRouteKey]bool{first.Route.Key(): true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.Route.ChannelUID != "ch_fallback" || second.ExecutionModel != "big-c" {
		t.Fatalf("second selection = %+v, want independent fallback route/model", second)
	}
}

func TestOverflowRedirectSkipsBoundAndSuspendedProfilesBeforeRouteSelection(t *testing.T) {
	t.Skip("obsolete: capacity overflow redirect removed")
	cfg := config.Config{ChatUpstream: []config.UpstreamConfig{
		{Name: "suspended", ChannelUID: "ch_suspended", Status: "suspended", BaseURL: "https://suspended.example.com", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"request": {ContextWindowTokens: 128_000}, "suspended-big": {ContextWindowTokens: 1_000_000}}},
		{Name: "bound", ChannelUID: "ch_bound", LogicalChannelUID: "lc_bound", Status: "active", BaseURL: "https://bound.example.com", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"request": {ContextWindowTokens: 128_000}, "bound-big": {ContextWindowTokens: 1_000_000}}},
		{Name: "usable", ChannelUID: "ch_usable", Status: "active", BaseURL: "https://usable.example.com", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"request": {ContextWindowTokens: 128_000}, "usable-big": {ContextWindowTokens: 1_000_000}}},
	}, LogicalChannels: []config.LogicalChannel{{LogicalChannelUID: "lc_bound", ProtocolModelPreferences: config.ProtocolModelPreferences{"responses": {"bound-big"}}}}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.SetOverflowCandidateProvider(func(context.Context, ChannelKind, string, int) []ChannelInfo {
		return []ChannelInfo{
			{Route: ChannelRouteRef{Kind: "chat", Index: 0, ChannelUID: "ch_suspended"}, Index: 0, Name: "suspended", Status: "suspended", ActualModel: "suspended-big", OverflowRedirect: true},
			{Route: ChannelRouteRef{Kind: "chat", Index: 1, ChannelUID: "ch_bound"}, Index: 1, Name: "bound", Status: "active", ActualModel: "bound-big", OverflowRedirect: true, Priority: 1},
			{Route: ChannelRouteRef{Kind: "chat", Index: 2, ChannelUID: "ch_usable"}, Index: 2, Name: "usable", Status: "active", ActualModel: "usable-big", OverflowRedirect: true, Priority: 2},
		}
	})
	selected, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindChat, Model: "request", ContextRequirement: &ContextRequirement{InputTokens: 600_000, RequiredTokens: 608_000}})
	if err != nil {
		t.Fatal(err)
	}
	if selected.Route.ChannelUID != "ch_usable" || selected.CandidateCount != 1 || selected.ExecutionModel != "usable-big" {
		t.Fatalf("selected %+v, want only usable route", selected)
	}
}

func TestOverflowRedirectKeepsSecondModelWhenFirstViolatesBinding(t *testing.T) {
	t.Skip("obsolete: capacity overflow redirect removed")
	cfg := config.Config{ChatUpstream: []config.UpstreamConfig{
		{Name: "route", ChannelUID: "ch_route", LogicalChannelUID: "lc_route", Status: "active", BaseURL: "https://route.example.com", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{
			"request": {ContextWindowTokens: 128_000}, "forbidden": {ContextWindowTokens: 1_000_000}, "allowed": {ContextWindowTokens: 1_000_000},
		}},
	}, LogicalChannels: []config.LogicalChannel{{LogicalChannelUID: "lc_route", ProtocolModelPreferences: config.ProtocolModelPreferences{"responses": {"forbidden"}}}}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.SetOverflowCandidateProvider(func(context.Context, ChannelKind, string, int) []ChannelInfo {
		return []ChannelInfo{
			{Route: ChannelRouteRef{Kind: "chat", Index: 0, ChannelUID: "ch_route"}, Index: 0, Name: "route", Status: "active", ActualModel: "forbidden", OverflowRedirect: true},
			{Route: ChannelRouteRef{Kind: "chat", Index: 0, ChannelUID: "ch_route"}, Index: 0, Name: "route", Status: "active", ActualModel: "allowed", OverflowRedirect: true, Priority: 1},
		}
	})
	selected, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindChat, Model: "request", ContextRequirement: &ContextRequirement{InputTokens: 600_000, RequiredTokens: 608_000}})
	if err != nil {
		t.Fatal(err)
	}
	if selected.ExecutionModel != "allowed" || selected.CandidateCount != 1 {
		t.Fatalf("selected %+v, want allowed second model on sole route", selected)
	}
}

func TestOverflowRedirectTraceIdentifiesProtocolBindingRejection(t *testing.T) {
	t.Skip("obsolete: capacity overflow redirect removed")
	cfg := config.Config{ChatUpstream: []config.UpstreamConfig{
		{Name: "bound", ChannelUID: "ch_bound", LogicalChannelUID: "lc_bound", Status: "active", BaseURL: "https://bound.example.com", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"request": {ContextWindowTokens: 128_000}, "other": {ContextWindowTokens: 1_000_000}}},
	}, LogicalChannels: []config.LogicalChannel{{LogicalChannelUID: "lc_bound", ProtocolModelPreferences: config.ProtocolModelPreferences{"responses": {"other"}}}}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.SetOverflowCandidateProvider(func(context.Context, ChannelKind, string, int) []ChannelInfo {
		return []ChannelInfo{{Route: ChannelRouteRef{Kind: "chat", Index: 0, ChannelUID: "ch_bound"}, Index: 0, Name: "bound", Status: "active", ActualModel: "other", OverflowRedirect: true}}
	})
	_, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindChat, Model: "request", ContextRequirement: &ContextRequirement{InputTokens: 600_000, RequiredTokens: 608_000}})
	if err == nil {
		t.Fatal("expected protocol policy error")
	}
	if _, capacity := AsContextCapacityError(err); capacity {
		t.Fatalf("protocol binding must not be disguised as capacity: %v", err)
	}
	trace, ok := SelectionTraceFromError(err)
	if !ok {
		t.Fatalf("missing selection trace: %v", err)
	}
	for _, skipped := range trace.Candidates {
		if skipped.Route.ChannelUID == "ch_bound" && skipped.Stage == "overflow_redirect_protocol_preference" && skipped.Reason == "binding_conflict" {
			return
		}
	}
	t.Fatalf("missing protocol-binding rejection in trace: %+v", trace.Candidates)
}

func TestOverflowRedirectReachesFifthProtocolEligibleRoute(t *testing.T) {
	t.Skip("obsolete: capacity overflow redirect removed")
	cfg := config.Config{ChatUpstream: []config.UpstreamConfig{
		{Name: "suspended", ChannelUID: "ch_susp", Status: "suspended", BaseURL: "https://susp.example.com", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"request": {ContextWindowTokens: 128_000}, "big": {ContextWindowTokens: 1_000_000}}},
		{Name: "bound-a", ChannelUID: "ch_a", LogicalChannelUID: "lc_a", Status: "active", BaseURL: "https://a.example.com", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"request": {ContextWindowTokens: 128_000}, "big": {ContextWindowTokens: 1_000_000}}},
		{Name: "bound-b", ChannelUID: "ch_b", LogicalChannelUID: "lc_b", Status: "active", BaseURL: "https://b.example.com", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"request": {ContextWindowTokens: 128_000}, "big": {ContextWindowTokens: 1_000_000}}},
		{Name: "bound-c", ChannelUID: "ch_c", LogicalChannelUID: "lc_c", Status: "active", BaseURL: "https://c.example.com", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"request": {ContextWindowTokens: 128_000}, "big": {ContextWindowTokens: 1_000_000}}},
		{Name: "fifth", ChannelUID: "ch_fifth", Status: "active", BaseURL: "https://fifth.example.com", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"request": {ContextWindowTokens: 128_000}, "big": {ContextWindowTokens: 1_000_000}}},
	}, LogicalChannels: []config.LogicalChannel{
		{LogicalChannelUID: "lc_a", ProtocolModelPreferences: config.ProtocolModelPreferences{"responses": {"big"}}},
		{LogicalChannelUID: "lc_b", ProtocolModelPreferences: config.ProtocolModelPreferences{"responses": {"big"}}},
		{LogicalChannelUID: "lc_c", ProtocolModelPreferences: config.ProtocolModelPreferences{"responses": {"big"}}},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.SetOverflowCandidateProvider(func(context.Context, ChannelKind, string, int) []ChannelInfo {
		result := make([]ChannelInfo, 0, 5)
		for i, upstream := range cfg.ChatUpstream {
			result = append(result, ChannelInfo{Route: ChannelRouteRef{Kind: "chat", Index: i, ChannelUID: upstream.ChannelUID}, Index: i, Name: upstream.Name, Status: upstream.Status, ActualModel: "big", OverflowRedirect: true, Priority: i})
		}
		return result
	})
	selected, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindChat, Model: "request", ContextRequirement: &ContextRequirement{InputTokens: 600_000, RequiredTokens: 608_000}})
	if err != nil {
		t.Fatal(err)
	}
	if selected.Route.ChannelUID != "ch_fifth" || selected.CandidateCount != 1 {
		t.Fatalf("selection = %+v, want fifth route as sole executable candidate", selected)
	}
}

func TestGeminiOverflowDoesNotSelectOtherPhysicalProtocol(t *testing.T) {
	t.Skip("obsolete: capacity overflow redirect removed")
	cfg := config.Config{GeminiUpstream: []config.UpstreamConfig{{Name: "small", ChannelUID: "ch_gemini", Status: "active", BaseURL: "https://gemini.example", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"request": {ContextWindowTokens: 128_000}}}, {Name: "large", ChannelUID: "ch_large", Status: "active", BaseURL: "https://large.example", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"large": {ContextWindowTokens: 1_000_000}}}}, ChatUpstream: []config.UpstreamConfig{{Name: "chat", ChannelUID: "ch_chat", Status: "active", BaseURL: "https://chat.example", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"large": {ContextWindowTokens: 1_000_000}}}}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.SetOverflowCandidateProvider(func(context.Context, ChannelKind, string, int) []ChannelInfo {
		return []ChannelInfo{
			{Route: ChannelRouteRef{Kind: "chat", Index: 0, ChannelUID: "ch_chat"}, Index: 0, Status: "active", ActualModel: "large", OverflowRedirect: true},
			{Route: ChannelRouteRef{Kind: "gemini", Index: 1, ChannelUID: "ch_large"}, Index: 1, Status: "active", ActualModel: "large", OverflowRedirect: true, Priority: 1},
		}
	})
	selected, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindGemini, Model: "request", ContextRequirement: &ContextRequirement{InputTokens: 600_000, RequiredTokens: 608_000}})
	if err != nil {
		t.Fatal(err)
	}
	if selected.Route.Kind != "gemini" || selected.Route.ChannelUID != "ch_large" {
		t.Fatalf("Gemini handler cannot execute cross-kind route: %+v", selected)
	}
}

func TestOverflowRedirectGeminiUsesSelectedPhysicalModel(t *testing.T) {
	t.Skip("obsolete: capacity overflow redirect removed")
	cfg := config.Config{GeminiUpstream: []config.UpstreamConfig{{Name: "small", ChannelUID: "ch_small", Status: "active", BaseURL: "https://small.example", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"request": {ContextWindowTokens: 128_000}}}, {Name: "large", ChannelUID: "ch_large", Status: "active", BaseURL: "https://large.example", APIKeys: []string{"test"}, ModelCapabilities: map[string]config.UpstreamModelCapability{"large-model": {ContextWindowTokens: 1_000_000}}}}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.SetOverflowCandidateProvider(func(context.Context, ChannelKind, string, int) []ChannelInfo {
		return []ChannelInfo{{Route: ChannelRouteRef{Kind: "gemini", Index: 1, ChannelUID: "ch_large"}, Index: 1, Status: "active", ActualModel: "large-model", OverflowRedirect: true}}
	})
	selected, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindGemini, Model: "request", ContextRequirement: &ContextRequirement{InputTokens: 600_000, RequiredTokens: 608_000}})
	if err != nil {
		t.Fatal(err)
	}
	if selected.ExecutionModel != "large-model" || selected.Route.Kind != "gemini" {
		t.Fatalf("selected %+v, want executable same-protocol model", selected)
	}
}

// TestSelectChannelWithOptionsOverflowInjection 验证容量错误分支的跨协议注入：
// 请求协议候选全灭（无试探档）时，注入候选被选中并携带执行模型与标记。
func TestSelectChannelWithOptionsOverflowInjection(t *testing.T) {
	t.Skip("obsolete: capacity overflow redirect removed")
	cfg := config.Config{
		ResponsesUpstream: []config.UpstreamConfig{
			{
				Name: "tiny", Status: "active", ChannelUID: "ch_tiny",
				BaseURL: "https://tiny.example.com", APIKeys: []string{"sk-test"},
				ModelCapabilities: map[string]config.UpstreamModelCapability{
					"gpt-5.6-sol": {ContextWindowTokens: 128_000}, // 无 tiers：不可试探
				},
			},
		},
		ChatUpstream: []config.UpstreamConfig{
			{
				Name: "big-chat", Status: "active", ChannelUID: "ch_bigchat",
				BaseURL: "https://bigchat.example.com", APIKeys: []string{"sk-test"},
				ModelCapabilities: map[string]config.UpstreamModelCapability{
					"chat-premium-big": {ContextWindowTokens: 1_000_000},
				},
			},
		},
	}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	s.SetOverflowCandidateProvider(func(ctx context.Context, kind ChannelKind, model string, inputTokens int) []ChannelInfo {
		if inputTokens < 600_000 {
			return nil
		}
		return []ChannelInfo{{
			Route:            ChannelRouteRef{Kind: string(ChannelKindChat), Index: 0, ChannelUID: "ch_bigchat"},
			Index:            0,
			Name:             "big-chat",
			Priority:         0,
			Status:           "active",
			ActualModel:      "chat-premium-big",
			OverflowRedirect: true,
		}}
	})

	// 600K 输入：responses 渠道 128K 全灭且不可试探 → 注入 chat 候选被选中
	selection, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{
		Kind:               ChannelKindResponses,
		Model:              "gpt-5.6-sol",
		ContextRequirement: &ContextRequirement{InputTokens: 600_000, RequiredTokens: 608_000},
	})
	if err != nil {
		t.Fatalf("注入候选应被选中: %v", err)
	}
	if selection.ExecutionModel != "chat-premium-big" {
		t.Fatalf("ExecutionModel = %q, want chat-premium-big", selection.ExecutionModel)
	}
	if !selection.OverflowRedirect {
		t.Fatal("SelectionResult.OverflowRedirect 应为 true")
	}
	if selection.Route.Kind != string(ChannelKindChat) {
		t.Fatalf("Route.Kind = %q, want chat（跨协议执行）", selection.Route.Kind)
	}

	// 500K 输入：注入器不提供候选 → 原容量错误透传
	_, err = s.SelectChannelWithOptions(context.Background(), SelectionOptions{
		Kind:               ChannelKindResponses,
		Model:              "gpt-5.6-sol",
		ContextRequirement: &ContextRequirement{InputTokens: 500_000, RequiredTokens: 508_000},
	})
	if _, ok := AsContextCapacityError(err); !ok {
		t.Fatalf("无注入候选时应返回容量错误, got %v", err)
	}

	// 1.1M 输入超过注入目标模型 1M 窗口：必须保留容量错误，不能清成普通选路失败。
	_, err = s.SelectChannelWithOptions(context.Background(), SelectionOptions{
		Kind:               ChannelKindResponses,
		Model:              "gpt-5.6-sol",
		ContextRequirement: &ContextRequirement{InputTokens: 1_100_000, RequiredTokens: 1_108_000},
	})
	if _, ok := AsContextCapacityError(err); !ok {
		t.Fatalf("目标模型窗口不足应返回容量错误, got %v", err)
	}

	// 若候选满足容量，但被候选策略过滤，则返回策略错误而非容量错误。
	filteredScheduler, filteredCleanup := createTestScheduler(t, cfg)
	defer filteredCleanup()
	filteredScheduler.SetOverflowCandidateProvider(func(context.Context, ChannelKind, string, int) []ChannelInfo {
		return []ChannelInfo{{Route: ChannelRouteRef{Kind: string(ChannelKindChat), Index: 0, ChannelUID: "ch_bigchat"}, Index: 0, Name: "big-chat", Status: "active", ActualModel: "chat-premium-big", OverflowRedirect: true}}
	})
	_, err = filteredScheduler.SelectChannelWithOptions(context.Background(), SelectionOptions{
		Kind: ChannelKindResponses, Model: "gpt-5.6-sol",
		ContextRequirement: &ContextRequirement{InputTokens: 600_000, RequiredTokens: 608_000},
		CandidateFilter: func([]ChannelInfo, func(ChannelInfo) *config.UpstreamConfig, func(ChannelInfo, *config.UpstreamConfig) bool) ([]ChannelInfo, error) {
			return nil, nil
		},
	})
	if _, ok := AsContextCapacityError(err); ok || err == nil {
		t.Fatalf("候选策略过滤必须保留策略错误，不得伪装容量错误: %v", err)
	}
}
