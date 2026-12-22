package autopilot

import (
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

// stubLearnedToolCallUnsupported 用内存桩替换实测工具调用不支持查询，避免测试依赖落盘的共享兼容性记忆。
func stubLearnedToolCallUnsupported(t *testing.T, unsupported map[string]bool) {
	t.Helper()
	original := learnedToolCallUnsupportedLookup
	learnedToolCallUnsupportedLookup = func(channelUID, model string) bool {
		return unsupported[channelUID+"|"+model]
	}
	t.Cleanup(func() { learnedToolCallUnsupportedLookup = original })
}

// 未绑定 key 的旧候选不能继承另一 key 的负面记忆。
func TestUnboundKeyDoesNotInheritToolCallNegative(t *testing.T) {
	stubLearnedToolCallUnsupported(t, map[string]bool{"ch_relay#messages|fake-model": true})

	router := NewSmartRouter(nil, nil, nil, nil)
	upstream := &config.UpstreamConfig{
		ChannelUID: "ch_relay",
		ModelCapabilities: map[string]config.UpstreamModelCapability{
			"fake-model": {Capabilities: map[string]bool{"toolCalls": true}},
		},
	}
	entry := router.buildChannelEntry(
		scheduler.ChannelInfo{Index: 0, Name: "relay", Status: "active"},
		upstream,
		"messages",
		"fake-model",
		nil,
	)

	if entry.ToolCallSupport != CapabilitySupportSupported {
		t.Fatalf("未绑定 key 的候选不应继承另一 key 的负面记忆: %v", entry.ToolCallSupport)
	}
	reasons := routingHardConstraintReasons(&RequestProfile{ToolUseNeed: true}, &entry)
	if len(reasons) != 0 {
		t.Fatalf("未绑定 key 时不能继承其他 key 的负结论: %v", reasons)
	}

	// 无工具需求的请求不受学习结论影响
	if reasons := routingHardConstraintReasons(&RequestProfile{}, &entry); len(reasons) != 0 {
		t.Errorf("无工具需求不应被过滤, got %v", reasons)
	}
}

func TestUnknownToolCapabilityIsNotHardFiltered(t *testing.T) {
	stubLearnedToolCallUnsupported(t, nil)
	router := NewSmartRouter(nil, nil, nil, nil)
	upstream := &config.UpstreamConfig{ChannelUID: "ch_unknown", ModelCapabilities: map[string]config.UpstreamModelCapability{
		"unknown-model": {Capabilities: map[string]bool{"vision": true}},
	}}
	entry := router.buildChannelEntry(scheduler.ChannelInfo{Index: 0, Name: "unknown", Status: "active"}, upstream, "messages", "unknown-model", nil)
	if entry.ToolCallSupport != CapabilitySupportUnknown {
		t.Fatalf("support = %v, want unknown", entry.ToolCallSupport)
	}
	if reasons := routingHardConstraintReasons(&RequestProfile{ToolUseNeed: true}, &entry); len(reasons) != 0 {
		t.Fatalf("unknown capability must not be rejected, got %v", reasons)
	}
}

func TestExplicitRegistryToolCallFalseIsUnknownForRoute(t *testing.T) {
	stubLearnedToolCallUnsupported(t, nil)
	router := NewSmartRouter(nil, nil, nil, nil)
	upstream := &config.UpstreamConfig{ChannelUID: "ch_negative", ModelCapabilities: map[string]config.UpstreamModelCapability{
		"negative-model": {Capabilities: map[string]bool{"toolCalls": false}},
	}}
	entry := router.buildChannelEntry(scheduler.ChannelInfo{Index: 0, Name: "negative", Status: "active"}, upstream, "messages", "negative-model", nil)
	if entry.ToolCallSupport != CapabilitySupportUnknown {
		t.Fatalf("static model-level false cannot prove route unsupported, got %v", entry.ToolCallSupport)
	}
	if reasons := routingHardConstraintReasons(&RequestProfile{ToolUseNeed: true}, &entry); len(reasons) != 0 {
		t.Fatalf("unverified route must remain eligible, got %v", reasons)
	}
}

func TestLearnedNegativeOverridesPositiveRegistry(t *testing.T) {
	restore := config.SwapSharedChannelCompatCacheForTest(config.NewChannelCompatCache())
	defer restore()
	router := NewSmartRouter(nil, nil, nil, nil)
	upstream := &config.UpstreamConfig{ChannelUID: "ch_learned", ModelCapabilities: map[string]config.UpstreamModelCapability{
		"model": {Capabilities: map[string]bool{"toolCalls": true}},
	}}
	key := &routingKeyCandidate{KeyHash: "measured_key"}
	config.SharedChannelCompatCache().Record(config.ToolRouteIdentity(upstream, "messages"), key.KeyHash, "model", config.TraitNoToolCallSupport, true, config.CompatSourceProbe, "forced probe miss")
	entry := router.buildChannelEntryForKey(scheduler.ChannelInfo{Index: 0, Name: "learned", Status: "active"}, upstream, "messages", "model", nil, key, nil, "", "")
	if entry.ToolCallSupport != CapabilitySupportUnsupported {
		t.Fatalf("support = %v, want measured key unsupported", entry.ToolCallSupport)
	}
}

func TestPositiveRegistryEvidenceSurvivesOtherRoutesWhitelist(t *testing.T) {
	stubLearnedToolCallUnsupported(t, nil)
	oldRoutes := verifiedToolCallRoutesLookup
	oldModels := verifiedToolCallModelsLookup
	verifiedToolCallRoutesLookup = func(string) map[string]bool { return map[string]bool{"other#messages": true} }
	verifiedToolCallModelsLookup = func(string) map[string]bool { return nil }
	t.Cleanup(func() { verifiedToolCallRoutesLookup = oldRoutes; verifiedToolCallModelsLookup = oldModels })
	router := NewSmartRouter(nil, nil, nil, nil)
	upstream := &config.UpstreamConfig{ChannelUID: "ch_positive", ModelCapabilities: map[string]config.UpstreamModelCapability{
		"model": {Capabilities: map[string]bool{"toolCalls": true}},
	}}
	entry := router.buildChannelEntry(scheduler.ChannelInfo{Index: 0, Name: "positive", Status: "active"}, upstream, "messages", "model", nil)
	if entry.ToolCallSupport != CapabilitySupportSupported {
		t.Fatalf("other route's positive evidence must not downgrade support: %v", entry.ToolCallSupport)
	}
}

func TestPerKeyToolCallNegativeOnlyRejectsMatchingKey(t *testing.T) {
	restore := config.SwapSharedChannelCompatCacheForTest(config.NewChannelCompatCache())
	defer restore()
	up := &config.UpstreamConfig{ChannelUID: "ch_pair", ModelCapabilities: map[string]config.UpstreamModelCapability{
		"model": {Capabilities: map[string]bool{"toolCalls": true}},
	}}
	bad := &routingKeyCandidate{KeyHash: "bad_hash"}
	good := &routingKeyCandidate{KeyHash: "good_hash"}
	config.SharedChannelCompatCache().Record(config.ToolRouteIdentity(up, "responses"), bad.KeyHash, "model", config.TraitNoToolCallSupport, true, config.CompatSourceProbe, "forced probe miss")
	router := NewSmartRouter(nil, nil, nil, nil)
	channel := scheduler.ChannelInfo{Index: 0, Name: "pair", Status: "active"}
	badEntry := router.buildChannelEntryForKey(channel, up, "responses", "model", nil, bad, nil, "", "")
	goodEntry := router.buildChannelEntryForKey(channel, up, "responses", "model", nil, good, nil, "", "")
	if badEntry.ToolCallSupport != CapabilitySupportUnsupported || goodEntry.ToolCallSupport != CapabilitySupportSupported {
		t.Fatalf("bad/good support = %v/%v", badEntry.ToolCallSupport, goodEntry.ToolCallSupport)
	}
	if badEntry.ToolCallEvidence != "key_negative_probe" || goodEntry.ToolCallEvidence != "static_model_prior" {
		t.Fatalf("bad/good evidence = %q/%q", badEntry.ToolCallEvidence, goodEntry.ToolCallEvidence)
	}
	if len(routingHardConstraintReasons(&RequestProfile{ToolUseNeed: true}, &badEntry)) == 0 || len(routingHardConstraintReasons(&RequestProfile{ToolUseNeed: true}, &goodEntry)) != 0 {
		t.Fatal("hard filter must reject only the measured negative key")
	}
}

func TestNoLearnedToolCallUnsupportedKeepsRegistry(t *testing.T) {
	stubLearnedToolCallUnsupported(t, nil)

	router := NewSmartRouter(nil, nil, nil, nil)
	upstream := &config.UpstreamConfig{
		ChannelUID: "ch_fresh",
		ModelCapabilities: map[string]config.UpstreamModelCapability{
			"fresh-model": {Capabilities: map[string]bool{"toolCalls": true}},
		},
	}
	entry := router.buildChannelEntry(
		scheduler.ChannelInfo{Index: 0, Name: "fresh", Status: "active"},
		upstream,
		"messages",
		"fresh-model",
		nil,
	)

	if !entry.SupportsToolCalls {
		t.Fatal("SupportsToolCalls = false, want true（无学习记录时注册表结论不应被改变）")
	}
	if reasons := routingHardConstraintReasons(&RequestProfile{ToolUseNeed: true}, &entry); len(reasons) != 0 {
		t.Errorf("fail-open: got %v", reasons)
	}
}
