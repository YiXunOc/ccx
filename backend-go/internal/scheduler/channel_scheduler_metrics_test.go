package scheduler

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/quota"
	"github.com/BenedictKing/ccx/internal/ratelimit"
)

func TestDeleteChannelMetrics_SharedMetricsKeyPreserved(t *testing.T) {
	// 场景：两个渠道共享同一个 (BaseURL, APIKey) 组合
	// 删除其中一个渠道时，共享的 metricsKey 应该被保留

	testCases := []struct {
		name string
		kind ChannelKind
	}{
		{"Messages", ChannelKindMessages},
		{"Responses", ChannelKindResponses},
		{"Gemini", ChannelKindGemini},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			sharedBaseURL := "https://shared.example.com"
			sharedAPIKey := "sk-shared-key"

			// 根据渠道类型构建配置
			var cfg config.Config
			switch tc.kind {
			case ChannelKindMessages:
				cfg = config.Config{
					Upstream: []config.UpstreamConfig{
						{
							Name:       "channel-A",
							AccountUID: "shared-account",
							BaseURL:    sharedBaseURL,
							APIKeys:    []string{sharedAPIKey, "sk-exclusive-A"},
							Status:     "active",
							Priority:   1,
						},
						{
							Name:       "channel-B",
							AccountUID: "shared-account",
							BaseURL:    sharedBaseURL,
							APIKeys:    []string{sharedAPIKey},
							Status:     "active",
							Priority:   2,
						},
					},
				}
			case ChannelKindResponses:
				cfg = config.Config{
					ResponsesUpstream: []config.UpstreamConfig{
						{
							Name:       "channel-A",
							AccountUID: "shared-account",
							BaseURL:    sharedBaseURL,
							APIKeys:    []string{sharedAPIKey, "sk-exclusive-A"},
							Status:     "active",
							Priority:   1,
						},
						{
							Name:       "channel-B",
							AccountUID: "shared-account",
							BaseURL:    sharedBaseURL,
							APIKeys:    []string{sharedAPIKey},
							Status:     "active",
							Priority:   2,
						},
					},
				}
			case ChannelKindGemini:
				cfg = config.Config{
					GeminiUpstream: []config.UpstreamConfig{
						{
							Name:       "channel-A",
							AccountUID: "shared-account",
							BaseURL:    sharedBaseURL,
							APIKeys:    []string{sharedAPIKey, "sk-exclusive-A"},
							Status:     "active",
							Priority:   1,
						},
						{
							Name:       "channel-B",
							AccountUID: "shared-account",
							BaseURL:    sharedBaseURL,
							APIKeys:    []string{sharedAPIKey},
							Status:     "active",
							Priority:   2,
						},
					},
				}
			}

			scheduler, cleanup := createTestScheduler(t, cfg)
			defer cleanup()

			// 根据渠道类型获取对应的 metricsManager
			var metricsManager *metrics.MetricsManager
			switch tc.kind {
			case ChannelKindMessages:
				metricsManager = scheduler.messagesMetricsManager
			case ChannelKindResponses:
				metricsManager = scheduler.responsesMetricsManager
			case ChannelKindGemini:
				metricsManager = scheduler.geminiMetricsManager
			}

			// 为所有 key 记录一些指标
			metricsManager.RecordSuccess(sharedBaseURL, sharedAPIKey, tcServiceType(tc.kind), "")
			metricsManager.RecordSuccess(sharedBaseURL, "sk-exclusive-A", tcServiceType(tc.kind), "")

			// 验证指标存在
			sharedMetricsKey := metrics.GenerateMetricsIdentityKey(sharedBaseURL, sharedAPIKey, tcServiceType(tc.kind))
			exclusiveMetricsKey := metrics.GenerateMetricsIdentityKey(sharedBaseURL, "sk-exclusive-A", tcServiceType(tc.kind))

			if !hasMetricsKey(metricsManager.GetAllKeyMetrics(), sharedMetricsKey) {
				t.Fatal("共享 metricsKey 应该存在")
			}
			if !hasMetricsKey(metricsManager.GetAllKeyMetrics(), exclusiveMetricsKey) {
				t.Fatal("独占 metricsKey 应该存在")
			}

			// 从配置中移除 channel-A
			var channelAConfig config.UpstreamConfig
			var err error
			switch tc.kind {
			case ChannelKindMessages:
				channelAConfig = cfg.Upstream[0]
				_, err = scheduler.configManager.RemoveUpstream(0)
			case ChannelKindResponses:
				channelAConfig = cfg.ResponsesUpstream[0]
				_, err = scheduler.configManager.RemoveResponsesUpstream(0)
			case ChannelKindGemini:
				channelAConfig = cfg.GeminiUpstream[0]
				_, err = scheduler.configManager.RemoveGeminiUpstream(0)
			}
			if err != nil {
				t.Fatalf("移除渠道失败: %v", err)
			}

			// 调用 DeleteChannelMetrics
			scheduler.DeleteChannelMetrics(&channelAConfig, tc.kind)

			// 验证结果
			// 共享的 metricsKey 应该被保留（因为 channel-B 还在使用）
			if !hasMetricsKey(metricsManager.GetAllKeyMetrics(), sharedMetricsKey) {
				t.Error("共享 metricsKey 应该被保留，但被删除了")
			}

			// 独占的 metricsKey 应该被删除
			if hasMetricsKey(metricsManager.GetAllKeyMetrics(), exclusiveMetricsKey) {
				t.Error("独占 metricsKey 应该被删除，但仍然存在")
			}
		})
	}
}

// TestDeleteChannelMetrics_AllExclusiveKeysDeleted 测试删除渠道时所有独占的 metricsKey 都被删除
func TestDeleteChannelMetrics_AllExclusiveKeysDeleted(t *testing.T) {
	// 场景：渠道有多个独占的 (BaseURL, APIKey) 组合
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:     "channel-to-delete",
				BaseURL:  "https://exclusive.example.com",
				APIKeys:  []string{"sk-key-1", "sk-key-2"},
				Status:   "active",
				Priority: 1,
			},
			{
				Name:     "other-channel",
				BaseURL:  "https://other.example.com",
				APIKeys:  []string{"sk-other-key"},
				Status:   "active",
				Priority: 2,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	metricsManager := scheduler.messagesMetricsManager

	// 为所有 key 记录指标
	metricsManager.RecordSuccess("https://exclusive.example.com", "sk-key-1", "claude", "")
	metricsManager.RecordSuccess("https://exclusive.example.com", "sk-key-2", "claude", "")
	metricsManager.RecordSuccess("https://other.example.com", "sk-other-key", "claude", "")

	// 从配置中移除要删除的渠道
	channelToDelete := cfg.Upstream[0]
	_, err := scheduler.configManager.RemoveUpstream(0)
	if err != nil {
		t.Fatalf("移除渠道失败: %v", err)
	}

	// 调用 DeleteChannelMetrics
	scheduler.DeleteChannelMetrics(&channelToDelete, ChannelKindMessages)

	// 验证结果
	key1 := metrics.GenerateMetricsIdentityKey("https://exclusive.example.com", "sk-key-1", "claude")
	key2 := metrics.GenerateMetricsIdentityKey("https://exclusive.example.com", "sk-key-2", "claude")
	otherKey := metrics.GenerateMetricsIdentityKey("https://other.example.com", "sk-other-key", "claude")

	// 被删除渠道的所有 metricsKey 都应该被删除
	if hasMetricsKey(metricsManager.GetAllKeyMetrics(), key1) {
		t.Error("sk-key-1 的 metricsKey 应该被删除")
	}
	if hasMetricsKey(metricsManager.GetAllKeyMetrics(), key2) {
		t.Error("sk-key-2 的 metricsKey 应该被删除")
	}
	// 其他渠道的 metricsKey 应该保留
	if !hasMetricsKey(metricsManager.GetAllKeyMetrics(), otherKey) {
		t.Error("其他渠道的 metricsKey 应该被保留")
	}
}

// TestDeleteChannelMetrics_SkipsWhenUpstreamStillInConfig 测试前置条件守卫：渠道仍在配置中时跳过删除
func TestDeleteChannelMetrics_SkipsWhenUpstreamStillInConfig(t *testing.T) {
	// 场景：在渠道仍在配置中时调用 DeleteChannelMetrics
	// 应该记录警告但仍然执行（可能结果不正确）
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:     "channel-still-in-config",
				BaseURL:  "https://example.com",
				APIKeys:  []string{"sk-key"},
				Status:   "active",
				Priority: 1,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	metricsManager := scheduler.messagesMetricsManager
	metricsManager.RecordSuccess("https://example.com", "sk-key", "claude", "")

	// 不从配置中移除渠道，直接调用 DeleteChannelMetrics
	// 这违反了前置条件，但方法应该仍然执行（只是结果可能不正确）
	channelConfig := cfg.Upstream[0]
	scheduler.DeleteChannelMetrics(&channelConfig, ChannelKindMessages)

	// 由于渠道仍在配置中，collectUsedCombinations 会返回该组合
	// 因此 metricsKey 不会被删除
	metricsKey := metrics.GenerateMetricsIdentityKey("https://example.com", "sk-key", "claude")

	if !hasMetricsKey(metricsManager.GetAllKeyMetrics(), metricsKey) {
		t.Error("由于渠道仍在配置中，metricsKey 应该被保留（前置条件违反时的预期行为）")
	}
}

func TestDeleteChannelMetrics_DeletesOnlyRealServiceTypeIdentity(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:        "channel-to-delete",
				BaseURL:     "https://shared.example.com",
				APIKeys:     []string{"sk-key"},
				ServiceType: "gemini",
				Status:      "active",
				Priority:    1,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	metricsManager := scheduler.messagesMetricsManager
	metricsManager.RecordSuccess("https://shared.example.com", "sk-key", "openai", "")
	metricsManager.RecordSuccess("https://shared.example.com", "sk-key", "gemini", "")
	legacyKey := metrics.GenerateMetricsIdentityKey("https://shared.example.com", "sk-key", "openai")
	currentKey := metrics.GenerateMetricsIdentityKey("https://shared.example.com", "sk-key", "gemini")

	if !hasMetricsKey(metricsManager.GetAllKeyMetrics(), legacyKey) {
		t.Fatal("非真实 serviceType 的 metricsKey 应该存在")
	}
	if !hasMetricsKey(metricsManager.GetAllKeyMetrics(), currentKey) {
		t.Fatal("真实 serviceType 的 metricsKey 应该存在")
	}

	channelToDelete := cfg.Upstream[0]
	_, err := scheduler.configManager.RemoveUpstream(0)
	if err != nil {
		t.Fatalf("移除渠道失败: %v", err)
	}

	scheduler.DeleteChannelMetrics(&channelToDelete, ChannelKindMessages)

	if hasMetricsKey(metricsManager.GetAllKeyMetrics(), currentKey) {
		t.Error("真实 serviceType 的 metricsKey 应该被删除")
	}
	if !hasMetricsKey(metricsManager.GetAllKeyMetrics(), legacyKey) {
		t.Error("非真实 serviceType 的 metricsKey 不应被本次删除清理")
	}
}

func TestDeleteChannelMetrics_RemovesEquivalentLegacyMetricsKeys(t *testing.T) {
	serviceType := "claude"
	baseURLs := []string{"https://shared.example.com"}
	apiKeys := []string{"sk-key"}

	cfg := config.Config{
		Upstream: []config.UpstreamConfig{{
			Name:        "channel-to-delete",
			BaseURL:     baseURLs[0],
			APIKeys:     apiKeys,
			ServiceType: serviceType,
			Status:      "active",
			Priority:    1,
		}},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	metricsManager := scheduler.messagesMetricsManager
	deletedKeys := metricsManager.DeleteKeysForChannel(baseURLs, apiKeys, serviceType)
	identityKey := metrics.GenerateMetricsIdentityKey(baseURLs[0], apiKeys[0], serviceType)
	legacyKey := metrics.GenerateMetricsKey(baseURLs[0], apiKeys[0])

	if !containsString(deletedKeys, identityKey) {
		t.Fatalf("deletedKeys should contain identity key %s", identityKey)
	}
	if !containsString(deletedKeys, legacyKey) {
		t.Fatalf("deletedKeys should contain equivalent legacy key %s", legacyKey)
	}
}

func containsString(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}

// hasMetricsKey 辅助函数：检查 metricsKey 是否存在于指标列表中
func hasMetricsKey(allMetrics []*metrics.KeyMetrics, metricsKey string) bool {
	for _, m := range allMetrics {
		if m.MetricsKey == metricsKey {
			return true
		}
	}
	return false
}

func TestFallbackSkipsRuntimeCooldownChannel(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:     "unhealthy-channel",
				BaseURL:  "https://unhealthy.example.com",
				APIKeys:  []string{"sk-unhealthy"},
				Status:   "active",
				Priority: 1,
			},
			{
				Name:     "cooldown-channel",
				BaseURL:  "https://cooldown.example.com",
				APIKeys:  []string{"sk-cooldown"},
				Status:   "active",
				Priority: 2,
			},
			{
				Name:     "fallback-channel",
				BaseURL:  "https://fallback.example.com",
				APIKeys:  []string{"sk-fallback"},
				Status:   "active",
				Priority: 3,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	scheduler.MarkChannelCooldown(ChannelKindMessages, 1, time.Minute)

	activeChannels := []ChannelInfo{
		{Index: 1, Name: "cooldown-channel", Priority: 1, Status: "active"},
		{Index: 2, Name: "fallback-channel", Priority: 2, Status: "active"},
	}
	result, err := scheduler.selectFallbackChannel(activeChannels, map[int]bool{}, ChannelKindMessages)
	if err != nil {
		t.Fatalf("fallback 选择失败: %v", err)
	}
	if result.ChannelIndex != 2 {
		t.Fatalf("期望 fallback 跳过 cooldown 渠道并选择 index=2，实际为 index=%d", result.ChannelIndex)
	}
	if result.Reason != "fallback" {
		t.Fatalf("期望选择原因为 fallback，实际为 %s", result.Reason)
	}
}

func TestFallbackKeepsChannelWithHealthyKeyDespiteAggregateFailures(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:     "combined-unhealthy-channel",
				BaseURL:  "https://primary.example.com",
				BaseURLs: []string{"https://primary.example.com", "https://backup.example.com"},
				APIKeys:  []string{"sk-a", "sk-b"},
				Status:   "active",
				Priority: 1,
			},
			{
				Name:     "healthy-fallback-channel",
				BaseURL:  "https://healthy.example.com",
				APIKeys:  []string{"sk-healthy"},
				Status:   "active",
				Priority: 2,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	scheduler.messagesMetricsManager.UpdateCircuitBreakerConfig(metrics.CircuitBreakerParams{
		WindowSize:                   50,
		FailureThreshold:             0.85,
		ConsecutiveFailuresThreshold: 10,
	})

	baseURLs := []string{"https://primary.example.com", "https://backup.example.com"}
	apiKeys := []string{"sk-a", "sk-b"}
	for i := 0; i < 10; i++ {
		scheduler.messagesMetricsManager.RecordFailure(baseURLs[i%2], apiKeys[(i/2)%2], "claude", "")
	}

	activeChannels := []ChannelInfo{
		{Index: 0, Name: "combined-unhealthy-channel", Priority: 1, Status: "active"},
		{Index: 1, Name: "healthy-fallback-channel", Priority: 2, Status: "active"},
	}
	result, err := scheduler.selectFallbackChannel(activeChannels, map[int]bool{}, ChannelKindMessages)
	if err != nil {
		t.Fatalf("fallback 选择失败: %v", err)
	}
	if result.ChannelIndex != 0 {
		t.Fatalf("期望保留仍有健康 Key 的高优先级渠道 index=0，实际为 index=%d", result.ChannelIndex)
	}
}

func TestSmartFilterSamePriorityKeepsSmartOrderDespiteAggregateHealth(t *testing.T) {
	s, cleanup := createTestScheduler(t, config.Config{Upstream: []config.UpstreamConfig{
		{Name: "first", BaseURL: "https://first.example.com", APIKeys: []string{"sk-a", "sk-b", "sk-good"}, Status: "active", Priority: 1},
		{Name: "second", BaseURL: "https://second.example.com", APIKeys: []string{"sk-second"}, Status: "active", Priority: 1},
	}})
	defer cleanup()
	s.messagesMetricsManager.UpdateCircuitBreakerConfig(metrics.CircuitBreakerParams{WindowSize: 50, FailureThreshold: .85, ConsecutiveFailuresThreshold: 10})
	for i := 0; i < 10; i++ {
		key := "sk-a"
		if i%2 != 0 {
			key = "sk-b"
		}
		s.messagesMetricsManager.RecordFailure("https://first.example.com", key, "claude", "")
	}
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages,
		SmartFilter: func(_ context.Context, channels []ChannelInfo) []ChannelInfo { return channels },
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 0 {
		t.Fatalf("scheduler changed SmartFilter order using aggregate health: got %d", got.ChannelIndex)
	}
}

func TestSmartFilterOrderCanCrossConfiguredChannelPriority(t *testing.T) {
	s, cleanup := createTestScheduler(t, config.Config{Upstream: []config.UpstreamConfig{
		{Name: "first", BaseURL: "https://first.example.com", APIKeys: []string{"sk-a"}, Status: "active", Priority: 1},
		{Name: "second", BaseURL: "https://second.example.com", APIKeys: []string{"sk-b"}, Status: "active", Priority: 2},
	}})
	defer cleanup()
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages,
		SmartFilter: func(_ context.Context, channels []ChannelInfo) []ChannelInfo {
			return []ChannelInfo{channels[1], channels[0]}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 1 {
		t.Fatalf("smart candidate order was overridden by configured priority: got %d, want 1", got.ChannelIndex)
	}
}

func TestSmartFallbackKeepsRankedOrderAcrossPriorities(t *testing.T) {
	cfg := config.Config{Upstream: []config.UpstreamConfig{
		{Name: "priority-first", BaseURL: "https://first.example.com", APIKeys: []string{"sk-first"}, Status: "active", Priority: 1},
		{Name: "smart-first", BaseURL: "https://second.example.com", APIKeys: []string{"sk-second"}, Status: "active", Priority: 9},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	// Final degraded selector receives the already ranked smart list.
	channels := []ChannelInfo{{Index: 1, Priority: 9, Status: "active"}, {Index: 0, Priority: 1, Status: "active"}}
	got, err := s.selectFallbackChannel(channels, map[int]bool{}, ChannelKindMessages)
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 1 {
		t.Fatalf("smart fallback replaced ranked first route with priority route: got %d", got.ChannelIndex)
	}
}

func TestSmartFallbackPreservesSelectedExecutionPins(t *testing.T) {
	cfg := config.Config{Upstream: []config.UpstreamConfig{{Name: "a", ChannelUID: "a", BaseURL: "https://a.example.com", APIKeys: []string{"sk-a"}, Status: "active", Priority: 1}}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	channels := []ChannelInfo{{Route: ChannelRouteRef{Kind: string(ChannelKindMessages), Index: 0, ChannelUID: "a"}, Index: 0, Priority: 1, Status: "active", ActualModel: "mapped", PinnedKeyIdentity: "key-id", PinnedEndpointUID: "ep-target", MeasuredPin: true, PinnedEffort: "high", OverflowRedirect: true}}
	got, err := s.selectFallbackChannel(channels, map[int]bool{}, ChannelKindMessages)
	if err != nil {
		t.Fatal(err)
	}
	if got.ExecutionModel != "mapped" || got.ExecutionKeyIdentity != "key-id" || got.ExecutionEndpointUID != "ep-target" || !got.MeasuredPin || got.ExecutionEffort != "high" || !got.OverflowRedirect {
		t.Fatalf("fallback lost selected execution pins: model=%q key=%q endpoint=%q measured=%v effort=%q redirect=%v", got.ExecutionModel, got.ExecutionKeyIdentity, got.ExecutionEndpointUID, got.MeasuredPin, got.ExecutionEffort, got.OverflowRedirect)
	}
}

func TestOffModeFallbackKeepsPriorityAcrossInputOrder(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true}, Upstream: []config.UpstreamConfig{
		{Name: "primary", BaseURL: "https://first.example.com", APIKeys: []string{"sk-first"}, Status: "active", Priority: 1},
		{Name: "secondary", BaseURL: "https://second.example.com", APIKeys: []string{"sk-second"}, Status: "active", Priority: 9},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	channels := []ChannelInfo{{Index: 1, Priority: 9, Status: "active"}, {Index: 0, Priority: 1, Status: "active"}}
	got, err := s.selectFallbackChannel(channels, map[int]bool{}, ChannelKindMessages)
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 0 {
		t.Fatalf("off mode fallback lost configured primary: got %d", got.ChannelIndex)
	}
}

func TestAffinityPriorityToggleAppliesToNextSelection(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true}, Upstream: []config.UpstreamConfig{
		{Name: "primary", BaseURL: "https://primary.example.com", APIKeys: []string{"sk-a"}, Status: "active", Priority: 1},
		{Name: "affinity", BaseURL: "https://affinity.example.com", APIKeys: []string{"sk-b"}, Status: "active", Priority: 9},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":user", 1)
	selectRoute := func(want int) {
		t.Helper()
		got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, UserID: "user"})
		if err != nil || got.ChannelIndex != want {
			t.Fatalf("route=%v err=%v want=%d", got, err, want)
		}
	}
	selectRoute(0)
	if err := s.configManager.SetAffinityPriorityEnabled(true); err != nil {
		t.Fatal(err)
	}
	selectRoute(1)
	if err := s.configManager.SetAffinityPriorityEnabled(false); err != nil {
		t.Fatal(err)
	}
	selectRoute(0)
}

func TestAffinityPrioritySkipsUnusableAffinityBeforeReordering(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true, AffinityPriorityEnabled: true}, Upstream: []config.UpstreamConfig{
		{Name: "primary", BaseURL: "https://primary.example.com", APIKeys: []string{"sk-a"}, Status: "active", Priority: 1},
		{Name: "affinity", BaseURL: "https://affinity.example.com", APIKeys: []string{"sk-b"}, Status: "active", Priority: 9},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":user", 1)
	s.MarkChannelCooldown(ChannelKindMessages, 1, time.Minute)
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, UserID: "user"})
	if err != nil {
		t.Fatal(err)
	}
	for _, order := range got.Trace.Orders {
		if order.Name == "affinity_priority" {
			t.Fatalf("unusable affinity was promoted: %+v", order.Candidates)
		}
	}
	if got.ChannelIndex != 0 {
		t.Fatalf("route=%d want primary", got.ChannelIndex)
	}
}

func TestAffinityPriorityDoesNotRetryFailedRoute(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true, AffinityPriorityEnabled: true}, Upstream: []config.UpstreamConfig{
		{Name: "primary", BaseURL: "https://primary.example.com", APIKeys: []string{"sk-a"}, Status: "active", Priority: 1},
		{Name: "affinity", BaseURL: "https://affinity.example.com", APIKeys: []string{"sk-b"}, Status: "active", Priority: 9},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":user", 1)
	first, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, UserID: "user"})
	if err != nil || first.ChannelIndex != 1 {
		t.Fatalf("first=%v err=%v", first, err)
	}
	second, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, UserID: "user", FailedRoutes: map[ChannelRouteKey]bool{first.Route.Key(): true}})
	if err != nil || second.ChannelIndex != 0 {
		t.Fatalf("second=%v err=%v", second, err)
	}
}

func TestSmartModeDefaultAffinityDoesNotOverrideRankedPeer(t *testing.T) {
	cfg := config.Config{Upstream: []config.UpstreamConfig{
		{Name: "ranked", BaseURL: "https://ranked.example.com", APIKeys: []string{"sk-a"}, Status: "active", Priority: 1},
		{Name: "sticky", BaseURL: "https://sticky.example.com", APIKeys: []string{"sk-b"}, Status: "active", Priority: 1},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":user", 1)
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{
		Kind: ChannelKindMessages, UserID: "user",
		SmartFilter: func(_ context.Context, channels []ChannelInfo) []ChannelInfo { return channels },
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 0 {
		t.Fatalf("default smart ranking overridden by affinity: %d", got.ChannelIndex)
	}
}

func TestSelectionDoesNotDeadlockWhenProviderUpdatedDuringModelResolution(t *testing.T) {
	cfg := config.Config{Upstream: []config.UpstreamConfig{{Name: "first", BaseURL: "https://first.example.com", APIKeys: []string{"sk-a"}, Status: "active", Priority: 1}}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	entered := make(chan struct{})
	resume := make(chan struct{})
	s.SetModelSupportResolverProvider(func(_ context.Context, _ ChannelKind, _ *config.UpstreamConfig, _ string) (bool, string, string, string) {
		close(entered)
		<-resume
		return true, "", "", ""
	})
	done := make(chan error, 1)
	go func() {
		_, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, Model: "agent",
			ContextRequirement: &ContextRequirement{InputTokens: 1000, OutputTokens: 1000, RequiredTokens: 2000}})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("resolver was not entered")
	}
	updated := make(chan struct{})
	go func() { s.SetContextWindowResolverProvider(nil); close(updated) }()
	// Ensure the writer is queued before allowing selection to reach its next read-lock.
	select {
	case <-updated:
	case <-time.After(20 * time.Millisecond):
	}
	close(resume)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("selection deadlocked behind queued provider update")
	}
	select {
	case <-updated:
	case <-time.After(2 * time.Second):
		t.Fatal("provider update did not finish")
	}
}

func TestOffModeDoesNotSinkPriorityForQuotaPressure(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true}, Upstream: []config.UpstreamConfig{
		{Name: "first", ChannelUID: "quota-first", BaseURL: "https://first.example.com", APIKeys: []string{"sk-a"}, Status: "active", Priority: 1},
		{Name: "second", ChannelUID: "quota-second", BaseURL: "https://second.example.com", APIKeys: []string{"sk-b"}, Status: "active", Priority: 2},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	qm := quota.NewManager()
	limit, remaining := 10000.0, 500.0
	qm.UpdateChannelProviderAPI("quota-first", "account", []quota.Value{{Dimension: quota.DimTokens, Limit: &limit, Remaining: &remaining}}, nil)
	s.SetQuotaManager(qm)
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 0 {
		t.Fatalf("off mode quota pressure bypassed higher priority: got %d", got.ChannelIndex)
	}
}

func TestOffModeDoesNotSoftShedHigherPriorityChannel(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true}, Upstream: []config.UpstreamConfig{
		{Name: "first", BaseURL: "https://first.example.com", APIKeys: []string{"sk-a"}, Status: "active", Priority: 1, RateLimitRPM: 4, RateLimitWindowMinutes: 1},
		{Name: "second", BaseURL: "https://second.example.com", APIKeys: []string{"sk-b"}, Status: "active", Priority: 2},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	limiter := s.GetRateLimitManager().GetOrCreate("Messages", 0, ratelimit.Config{RPM: 4, WindowSeconds: 60})
	for i := 0; i < 2; i++ {
		release, err := limiter.Acquire(context.Background(), time.Millisecond, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		release()
	}
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 0 {
		t.Fatalf("off mode soft shed configured priority channel: got %d", got.ChannelIndex)
	}
}

func TestOffModeIgnoresExplicitSmartFilter(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true}, Upstream: []config.UpstreamConfig{
		{Name: "first", BaseURL: "https://first.example.com", APIKeys: []string{"sk-a"}, Status: "active", Priority: 1},
		{Name: "second", BaseURL: "https://second.example.com", APIKeys: []string{"sk-b"}, Status: "active", Priority: 2},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	called := false
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages,
		SmartFilter: func(_ context.Context, channels []ChannelInfo) []ChannelInfo { called = true; return channels[1:] },
	})
	if err != nil {
		t.Fatal(err)
	}
	if called || got.ChannelIndex != 0 {
		t.Fatalf("off mode applied smart filter: called=%v channel=%d", called, got.ChannelIndex)
	}
}

func TestOffModeStillDefersOutputClampFallback(t *testing.T) {
	t.Skip("obsolete: capacity/output preselection no longer applies")
	cfg := config.Config{
		AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true},
		ContextRouting:   config.ContextRoutingConfig{},
		Upstream: []config.UpstreamConfig{
			{Name: "clamp", BaseURL: "https://clamp.example.com", APIKeys: []string{"sk-clamp"}, Status: "active", Priority: 1,
				ModelCapabilities: map[string]config.UpstreamModelCapability{"agent": {ContextWindowTokens: 1000000, MaxOutputTokens: 64000}}},
			{Name: "exact", BaseURL: "https://exact.example.com", APIKeys: []string{"sk-exact"}, Status: "active", Priority: 2,
				ModelCapabilities: map[string]config.UpstreamModelCapability{"agent": {ContextWindowTokens: 1000000, MaxOutputTokens: 128000}}},
		},
	}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, Model: "agent",
		ContextRequirement: &ContextRequirement{InputTokens: 1000, OutputTokens: 128000, RequiredTokens: 129000, ExplicitOutputMax: true}})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 1 {
		t.Fatalf("output-capable route should precede clamp fallback: got %d", got.ChannelIndex)
	}
}

func TestAffinityDoesNotPromoteOutputClampFallback(t *testing.T) {
	cfg := config.Config{Upstream: []config.UpstreamConfig{
		{Name: "clamp", BaseURL: "https://clamp.example.com", APIKeys: []string{"sk-clamp"}, Status: "active", Priority: 1,
			ModelCapabilities: map[string]config.UpstreamModelCapability{"agent": {ContextWindowTokens: 1000000, MaxOutputTokens: 64000}}},
		{Name: "exact", BaseURL: "https://exact.example.com", APIKeys: []string{"sk-exact"}, Status: "active", Priority: 1,
			ModelCapabilities: map[string]config.UpstreamModelCapability{"agent": {ContextWindowTokens: 1000000, MaxOutputTokens: 128000}}},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":test-user:ctx-200k", 0)
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, Model: "agent", UserID: "test-user",
		ContextRequirement: &ContextRequirement{InputTokens: 1000, OutputTokens: 128000, RequiredTokens: 129000, ExplicitOutputMax: true}})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 1 {
		t.Fatalf("affinity promoted output clamp candidate over exact-capacity route: got %d", got.ChannelIndex)
	}
}

func TestAffinityPriorityDoesNotPromoteRateLimitedSoftCandidate(t *testing.T) {
	cfg := config.Config{
		AutopilotRouting: config.AutopilotRoutingConfig{AffinityPriorityEnabled: true},
		Upstream: []config.UpstreamConfig{
			{Name: "soft-affinity", BaseURL: "https://soft.example.com", APIKeys: []string{"sk-soft"}, Status: "active", Priority: 1, RateLimitRPM: 4, RateLimitWindowMinutes: 1},
			{Name: "normal", BaseURL: "https://normal.example.com", APIKeys: []string{"sk-normal"}, Status: "active", Priority: 2},
		},
	}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	limiter := s.GetRateLimitManager().GetOrCreate("Messages", 0, ratelimit.Config{RPM: 4, WindowSeconds: 60})
	for i := 0; i < 2; i++ {
		release, err := limiter.Acquire(context.Background(), time.Millisecond, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		release()
	}
	s.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":affinity-user", 0)

	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, UserID: "affinity-user"})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 1 || got.Reason != "priority_order" {
		t.Fatalf("soft-skipped affinity bypassed normal candidate: got route=%d reason=%s", got.ChannelIndex, got.Reason)
	}
}

func TestAffinityPriorityEnabledFallsBackNormallyWhenAffinityIsSoftCandidate(t *testing.T) {
	cfg := config.Config{
		AutopilotRouting: config.AutopilotRoutingConfig{AffinityPriorityEnabled: true},
		Upstream: []config.UpstreamConfig{
			{Name: "soft-affinity", BaseURL: "https://soft.example.com", APIKeys: []string{"sk-soft"}, Status: "active", Priority: 1, RateLimitRPM: 4, RateLimitWindowMinutes: 1},
		},
	}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	limiter := s.GetRateLimitManager().GetOrCreate("Messages", 0, ratelimit.Config{RPM: 4, WindowSeconds: 60})
	for i := 0; i < 2; i++ {
		release, err := limiter.Acquire(context.Background(), time.Millisecond, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		release()
	}
	s.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":affinity-user", 0)

	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, UserID: "affinity-user"})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 0 || got.Reason != "rate_limit_pressure" {
		t.Fatalf("sole soft affinity fallback changed: got route=%d reason=%s", got.ChannelIndex, got.Reason)
	}
}

func TestAffinityPriorityDoesNotBypassVisionReservation(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{AffinityPriorityEnabled: true}, Upstream: []config.UpstreamConfig{
		{Name: "text", BaseURL: "https://text.example.com", APIKeys: []string{"sk-text"}, Status: "active", Priority: 1, NoVision: true, RateLimitRPM: 4, RateLimitWindowMinutes: 1},
		{Name: "vision", BaseURL: "https://vision.example.com", APIKeys: []string{"sk-vision"}, Status: "active", Priority: 2},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	limiter := s.GetRateLimitManager().GetOrCreate("Messages", 0, ratelimit.Config{RPM: 4, WindowSeconds: 60})
	for i := 0; i < 2; i++ {
		release, err := limiter.Acquire(context.Background(), time.Millisecond, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		release()
	}
	s.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":user", 1)
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, UserID: "user"})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 0 || got.Reason != "rate_limit_pressure" {
		t.Fatalf("vision affinity bypassed reservation: route=%d reason=%s", got.ChannelIndex, got.Reason)
	}
}

func TestRuntimeKeyAvailabilityRespectsEndpointBinding(t *testing.T) {
	const primary = "https://primary.example.com"
	const backup = "https://backup.example.com"
	cfg := config.Config{Upstream: []config.UpstreamConfig{
		{Name: "bound", BaseURL: primary, BaseURLs: []string{primary, backup},
			APIKeys: []string{"sk-a", "sk-b"}, APIKeyConfigs: []config.APIKeyConfig{
				{Key: "sk-a", BaseURL: primary}, {Key: "sk-b", BaseURL: backup}}, Status: "active", Priority: 1},
		{Name: "fallback", BaseURL: "https://fallback.example.com", APIKeys: []string{"sk-fallback"}, Status: "active", Priority: 2},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	mm := s.messagesMetricsManager
	mm.UpdateCircuitBreakerConfig(metrics.CircuitBreakerParams{WindowSize: 50, FailureThreshold: .85, ConsecutiveFailuresThreshold: 10})
	for i := 0; i < 10; i++ {
		mm.RecordFailure(primary, "sk-a", "claude", "")
		mm.RecordFailure(backup, "sk-b", "claude", "")
	}
	upstream := s.getUpstreamByIndex(0, ChannelKindMessages)
	if s.channelHasRuntimeKey(upstream, ChannelKindMessages) {
		t.Fatal("both bound identities are open; unrelated key/URL pairs must not appear available")
	}
}

func TestOffModeKeepsPriorityWhenChannelAggregateIsUnhealthy(t *testing.T) {
	cfg := config.Config{
		AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true},
		Upstream: []config.UpstreamConfig{
			{Name: "first", BaseURL: "https://first.example.com", APIKeys: []string{"sk-bad-a", "sk-bad-b", "sk-good"}, Status: "active", Priority: 1},
			{Name: "second", BaseURL: "https://second.example.com", APIKeys: []string{"sk-second"}, Status: "active", Priority: 2},
		},
	}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.messagesMetricsManager.UpdateCircuitBreakerConfig(metrics.CircuitBreakerParams{
		WindowSize: 50, FailureThreshold: .85, ConsecutiveFailuresThreshold: 10,
	})
	for i := 0; i < 10; i++ {
		key := "sk-bad-a"
		if i%2 != 0 {
			key = "sk-bad-b"
		}
		s.messagesMetricsManager.RecordFailure("https://first.example.com", key, "claude", "")
	}
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 0 {
		t.Fatalf("off mode skipped priority channel with healthy key: got %d", got.ChannelIndex)
	}
}

func TestOffModeFallbackKeepsPriorityDespiteAggregateFailures(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true}, Upstream: []config.UpstreamConfig{
		{Name: "first", BaseURL: "https://first.example.com", APIKeys: []string{"sk-a", "sk-b", "sk-good"}, Status: "active", Priority: 1},
		{Name: "second", BaseURL: "https://second.example.com", APIKeys: []string{"sk-second"}, Status: "active", Priority: 2},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.messagesMetricsManager.UpdateCircuitBreakerConfig(metrics.CircuitBreakerParams{WindowSize: 50, FailureThreshold: .85, ConsecutiveFailuresThreshold: 10})
	for i := 0; i < 10; i++ {
		key := "sk-a"
		if i%2 != 0 {
			key = "sk-b"
		}
		s.messagesMetricsManager.RecordFailure("https://first.example.com", key, "claude", "")
	}
	channels := []ChannelInfo{{Index: 0, Priority: 1, Status: "active"}, {Index: 1, Priority: 2, Status: "active"}}
	got, err := s.selectFallbackChannel(channels, map[int]bool{}, ChannelKindMessages)
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 0 {
		t.Fatalf("fallback bypassed first channel: got %d", got.ChannelIndex)
	}
}

func TestOffModeKeepsConfiguredOrderAtEqualPriority(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true}}
	for i := 0; i < 8; i++ {
		cfg.Upstream = append(cfg.Upstream, config.UpstreamConfig{
			Name: fmt.Sprintf("channel-%d", i), BaseURL: fmt.Sprintf("https://channel-%d.example.com", i),
			APIKeys: []string{fmt.Sprintf("sk-%d", i)}, Status: "active", Priority: 1,
		})
	}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	for i := 0; i < len(cfg.Upstream); i++ {
		failed := make(map[int]bool)
		for prev := 0; prev < i; prev++ {
			failed[prev] = true
		}
		got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, FailedChannels: failed})
		if err != nil {
			t.Fatal(err)
		}
		if got.ChannelIndex != i {
			t.Fatalf("equal-priority channel order: got %d, want %d", got.ChannelIndex, i)
		}
	}
}

func TestOffModeDoesNotPreferEqualPriorityAffinity(t *testing.T) {
	cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{KillSwitch: true}, Upstream: []config.UpstreamConfig{
		{Name: "first", BaseURL: "https://first.example.com", APIKeys: []string{"sk-a"}, Status: "active", Priority: 1},
		{Name: "second", BaseURL: "https://second.example.com", APIKeys: []string{"sk-b"}, Status: "active", Priority: 1},
	}}
	s, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	s.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":test-user", 1)
	got, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindMessages, UserID: "test-user"})
	if err != nil {
		t.Fatal(err)
	}
	if got.ChannelIndex != 0 {
		t.Fatalf("off mode affinity superseded configured order: got %d", got.ChannelIndex)
	}
}

func TestAffinityYieldToHigherPriorityHealthyChannel(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:     "high-priority-channel",
				BaseURL:  "https://high.example.com",
				APIKeys:  []string{"sk-high"},
				Status:   "active",
				Priority: 1,
			},
			{
				Name:     "affinity-channel",
				BaseURL:  "https://affinity.example.com",
				APIKeys:  []string{"sk-affinity"},
				Status:   "active",
				Priority: 9,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	scheduler.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":test-user", 1)

	result, err := scheduler.SelectChannel(context.Background(), "test-user", map[int]bool{}, ChannelKindMessages, "", "", "")
	if err != nil {
		t.Fatalf("选择渠道失败: %v", err)
	}

	if result.ChannelIndex != 0 {
		t.Fatalf("期望选择更高优先级渠道 index=0，实际为 index=%d", result.ChannelIndex)
	}
	if result.Reason != "priority_order" {
		t.Fatalf("期望选择原因为 priority_order，实际为 %s", result.Reason)
	}
}

func TestAffinityStillWorksWithoutHigherPriorityAlternative(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:     "affinity-channel",
				BaseURL:  "https://affinity.example.com",
				APIKeys:  []string{"sk-affinity"},
				Status:   "active",
				Priority: 1,
			},
			{
				Name:     "lower-priority-channel",
				BaseURL:  "https://low.example.com",
				APIKeys:  []string{"sk-low"},
				Status:   "active",
				Priority: 9,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	scheduler.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":test-user", 0)

	result, err := scheduler.SelectChannel(context.Background(), "test-user", map[int]bool{}, ChannelKindMessages, "", "", "")
	if err != nil {
		t.Fatalf("选择渠道失败: %v", err)
	}

	if result.ChannelIndex != 0 {
		t.Fatalf("期望继续选择亲和渠道 index=0，实际为 index=%d", result.ChannelIndex)
	}
	if result.Reason != "trace_affinity" {
		t.Fatalf("期望选择原因为 trace_affinity，实际为 %s", result.Reason)
	}
}

func TestAffinitySkipsRuntimeCooldownChannel(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:     "affinity-channel",
				BaseURL:  "https://affinity.example.com",
				APIKeys:  []string{"sk-affinity"},
				Status:   "active",
				Priority: 1,
			},
			{
				Name:     "fallback-channel",
				BaseURL:  "https://fallback.example.com",
				APIKeys:  []string{"sk-fallback"},
				Status:   "active",
				Priority: 2,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	scheduler.traceAffinity.SetPreferredChannel(string(ChannelKindMessages)+":test-user", 0)
	scheduler.MarkChannelCooldown(ChannelKindMessages, 0, time.Minute)

	result, err := scheduler.SelectChannel(context.Background(), "test-user", map[int]bool{}, ChannelKindMessages, "", "", "")
	if err != nil {
		t.Fatalf("选择渠道失败: %v", err)
	}
	if result.ChannelIndex != 1 {
		t.Fatalf("期望跳过 cooldown 亲和渠道并选择 index=1，实际为 index=%d", result.ChannelIndex)
	}
}

func TestSelectChannelSoftShiftsNewSessionsAtHalfRateLimit(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:                   "primary-channel",
				BaseURL:                "https://primary.example.com",
				APIKeys:                []string{"sk-primary"},
				Status:                 "active",
				Priority:               1,
				RateLimitRPM:           4,
				RateLimitWindowMinutes: 1,
			},
			{
				Name:     "next-channel",
				BaseURL:  "https://next.example.com",
				APIKeys:  []string{"sk-next"},
				Status:   "active",
				Priority: 2,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	limiter := scheduler.GetRateLimitManager().GetOrCreate("Messages", 0, ratelimit.Config{
		RPM:           4,
		WindowSeconds: 60,
	})
	now := time.Now()
	for i := 0; i < 2; i++ {
		release, err := limiter.Acquire(context.Background(), time.Millisecond, now)
		if err != nil {
			t.Fatalf("预置限速窗口失败: %v", err)
		}
		release()
	}

	result, err := scheduler.SelectChannel(context.Background(), "new-user", map[int]bool{}, ChannelKindMessages, "", "", "")
	if err != nil {
		t.Fatalf("选择渠道失败: %v", err)
	}
	if result.ChannelIndex != 1 {
		t.Fatalf("期望新会话在主渠道达到 50%% 后选择 index=1，实际为 index=%d", result.ChannelIndex)
	}
	if result.Reason != "priority_order" {
		t.Fatalf("期望选择原因为 priority_order，实际为 %s", result.Reason)
	}
}

func TestRateLimitSoftSheddingRequiresSustainedLowWater(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:     "primary-channel",
				BaseURL:  "https://primary.example.com",
				APIKeys:  []string{"sk-primary"},
				Status:   "active",
				Priority: 1,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	limiter := scheduler.GetRateLimitManager().GetOrCreate("Messages", 0, ratelimit.Config{
		MaxConcurrent: 10,
	})
	base := time.Now()
	releases := make([]func(), 0, 5)
	for i := 0; i < 5; i++ {
		release, err := limiter.Acquire(context.Background(), time.Millisecond, base)
		if err != nil {
			t.Fatalf("预置并发水位失败: %v", err)
		}
		releases = append(releases, release)
	}

	deferred, ratio, _ := scheduler.ShouldDeferForRateLimit(ChannelKindMessages, 0, "", ratelimit.Config{}, base)
	if !deferred || ratio < rateLimitLoadShedHighWatermark {
		t.Fatalf("期望 50%% 水位进入软分流，deferred=%v ratio=%.2f", deferred, ratio)
	}

	for _, release := range releases {
		release()
	}

	deferred, ratio, _ = scheduler.ShouldDeferForRateLimit(ChannelKindMessages, 0, "", ratelimit.Config{}, base.Add(time.Second))
	if !deferred || ratio >= rateLimitLoadShedLowWatermark {
		t.Fatalf("期望低水位未满 5 分钟仍保持软分流，deferred=%v ratio=%.2f", deferred, ratio)
	}

	deferred, ratio, _ = scheduler.ShouldDeferForRateLimit(ChannelKindMessages, 0, "", ratelimit.Config{}, base.Add(5*time.Minute+2*time.Second))
	if deferred || ratio >= rateLimitLoadShedLowWatermark {
		t.Fatalf("期望低水位持续 5 分钟后恢复，deferred=%v ratio=%.2f", deferred, ratio)
	}
}

func TestTextRequestReservesVisionChannelDuringSoftShedding(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:         "deepseek-text",
				BaseURL:      "https://deepseek.example.com",
				APIKeys:      []string{"sk-text"},
				Status:       "active",
				Priority:     1,
				NoVision:     true,
				RateLimitRPM: 10,
			},
			{
				Name:     "minimax-vision",
				BaseURL:  "https://minimax.example.com",
				APIKeys:  []string{"sk-vision"},
				Status:   "active",
				Priority: 2,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	limiter := scheduler.GetRateLimitManager().GetOrCreate("Messages", 0, ratelimit.Config{
		RPM:           10,
		WindowSeconds: 60,
	})
	now := time.Now()
	for i := 0; i < 5; i++ {
		release, err := limiter.Acquire(context.Background(), time.Millisecond, now)
		if err != nil {
			t.Fatalf("预置限速窗口失败: %v", err)
		}
		release()
	}

	result, err := scheduler.SelectChannelWithOptions(context.Background(), SelectionOptions{
		UserID:          "text-user",
		FailedChannels:  map[int]bool{},
		Kind:            ChannelKindMessages,
		HasImageContent: false,
	})
	if err != nil {
		t.Fatalf("选择渠道失败: %v", err)
	}
	if result.ChannelIndex != 0 {
		t.Fatalf("期望文本请求在 50%% 水位继续使用文本渠道 index=0，实际为 index=%d", result.ChannelIndex)
	}
	if result.Reason != "rate_limit_pressure" {
		t.Fatalf("期望选择原因为 rate_limit_pressure，实际为 %s", result.Reason)
	}
}

func TestTextRequestUsesVisionChannelAfterReserveWatermark(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:         "deepseek-text",
				BaseURL:      "https://deepseek.example.com",
				APIKeys:      []string{"sk-text"},
				Status:       "active",
				Priority:     1,
				NoVision:     true,
				RateLimitRPM: 10,
			},
			{
				Name:     "minimax-vision",
				BaseURL:  "https://minimax.example.com",
				APIKeys:  []string{"sk-vision"},
				Status:   "active",
				Priority: 2,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	limiter := scheduler.GetRateLimitManager().GetOrCreate("Messages", 0, ratelimit.Config{
		RPM:           10,
		WindowSeconds: 60,
	})
	now := time.Now()
	for i := 0; i < 8; i++ {
		release, err := limiter.Acquire(context.Background(), time.Millisecond, now)
		if err != nil {
			t.Fatalf("预置限速窗口失败: %v", err)
		}
		release()
	}

	result, err := scheduler.SelectChannelWithOptions(context.Background(), SelectionOptions{
		UserID:          "text-user",
		FailedChannels:  map[int]bool{},
		Kind:            ChannelKindMessages,
		HasImageContent: false,
	})
	if err != nil {
		t.Fatalf("选择渠道失败: %v", err)
	}
	if result.ChannelIndex != 1 {
		t.Fatalf("期望文本渠道达到 80%% 后可使用视觉渠道 index=1，实际为 index=%d", result.ChannelIndex)
	}
	if result.Reason != "priority_order" {
		t.Fatalf("期望选择原因为 priority_order，实际为 %s", result.Reason)
	}
}

func TestImageRequestCanUseVisionChannelDuringSoftShedding(t *testing.T) {
	cfg := config.Config{
		Upstream: []config.UpstreamConfig{
			{
				Name:         "deepseek-text",
				BaseURL:      "https://deepseek.example.com",
				APIKeys:      []string{"sk-text"},
				Status:       "active",
				Priority:     1,
				NoVision:     true,
				RateLimitRPM: 10,
			},
			{
				Name:     "minimax-vision",
				BaseURL:  "https://minimax.example.com",
				APIKeys:  []string{"sk-vision"},
				Status:   "active",
				Priority: 2,
			},
		},
	}

	scheduler, cleanup := createTestScheduler(t, cfg)
	defer cleanup()

	limiter := scheduler.GetRateLimitManager().GetOrCreate("Messages", 0, ratelimit.Config{
		RPM:           10,
		WindowSeconds: 60,
	})
	now := time.Now()
	for i := 0; i < 5; i++ {
		release, err := limiter.Acquire(context.Background(), time.Millisecond, now)
		if err != nil {
			t.Fatalf("预置限速窗口失败: %v", err)
		}
		release()
	}

	result, err := scheduler.SelectChannelWithOptions(context.Background(), SelectionOptions{
		UserID:          "vision-user",
		FailedChannels:  map[int]bool{},
		Kind:            ChannelKindMessages,
		HasImageContent: true,
	})
	if err != nil {
		t.Fatalf("选择渠道失败: %v", err)
	}
	if result.ChannelIndex != 1 {
		t.Fatalf("期望含图请求可使用视觉渠道 index=1，实际为 index=%d", result.ChannelIndex)
	}
	if result.Reason != "priority_order" {
		t.Fatalf("期望选择原因为 priority_order，实际为 %s", result.Reason)
	}
}
