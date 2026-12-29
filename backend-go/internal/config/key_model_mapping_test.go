package config

import (
	"encoding/json"
	"testing"
)

func TestKeyModelMappingPatchSharesOnlyMappingAndClears(t *testing.T) {
	var patch []APIKeyConfig
	if err := json.Unmarshal([]byte(`[{"key":"test-key","keyUid":"uid","modelMapping":{"Alias":"Target"}}]`), &patch); err != nil {
		t.Fatal(err)
	}
	config := Config{Upstream: []UpstreamConfig{{LogicalChannelUID: "logical", APIKeys: []string{"test-key"}, APIKeyConfigs: []APIKeyConfig{{Key: "test-key", KeyUID: "uid", BaseURL: "https://messages.example", RateLimitRPM: 15}}}}, ChatUpstream: []UpstreamConfig{{LogicalChannelUID: "logical", APIKeys: []string{"test-key"}, APIKeyConfigs: []APIKeyConfig{{Key: "test-key", KeyUID: "uid", BaseURL: "https://chat.example", RateLimitRPM: 30}}}, {LogicalChannelUID: "elsewhere", APIKeys: []string{"test-key"}}}}
	cm := &ConfigManager{config: config}
	up := &cm.config.Upstream[0]
	for _, value := range []string{`{"Alias":"Target"}`, `{}`} {
		if err := json.Unmarshal([]byte(`[{"key":"test-key","keyUid":"uid","modelMapping":`+value+`}]`), &patch); err != nil {
			t.Fatal(err)
		}
		applyAPIKeyConfigUpdate(up, UpstreamUpdate{APIKeyConfigsPatch: true, APIKeyConfigs: patch})
		cm.syncKeyModelMappingsAcrossLogicalGroupLocked(up, patch)
		for i, route := range []*UpstreamConfig{up, &cm.config.ChatUpstream[0]} {
			cfg := route.APIKeyConfigs[0]
			if cfg.RateLimitRPM != 15*(i+1) || cfg.BaseURL != []string{"https://messages.example", "https://chat.example"}[i] {
				t.Fatalf("unrelated config changed: %+v", cfg)
			}
			got, _ := json.Marshal(cfg.ModelMapping)
			if string(got) != value {
				t.Fatalf("route %d mapping=%s want %s", i, got, value)
			}
		}
		if len(cm.config.ChatUpstream[1].APIKeyConfigs) != 0 {
			t.Fatal("unrelated logical channel changed")
		}
		patch = nil
	}
}

func TestKeyModelMappingReloadClearAndIsolation(t *testing.T) {
	cm := setupTestConfigManager(t)
	logical, err := cm.CreateLogicalChannel(CreateLogicalChannelInput{Name: "mapping", BaseURLs: []string{"https://mapping.example"}, ModelMapping: map[string]string{"A": "default"}, Protocols: []CreateLogicalChannelProtocol{
		{Kind: "messages", ServiceType: "claude", APIKeys: []string{"fixture-key"}},
		{Kind: "chat", ServiceType: "openai", APIKeys: []string{"fixture-key"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		rules map[string]string
		want  string
	}{{map[string]string{"A": "override"}, "override"}, {map[string]string{}, "default"}} {
		_, err := cm.UpdateUpstream(0, UpstreamUpdate{APIKeyConfigsPatch: true, APIKeyConfigs: []APIKeyConfig{{Key: "fixture-key", ModelMapping: step.rules}}})
		if err != nil {
			t.Fatal(err)
		}
		reopened, err := NewConfigManager(cm.configFile, cm.backupDir)
		if err != nil {
			t.Fatal(err)
		}
		current := reopened.GetConfig()
		_ = reopened.Close()
		for _, route := range []UpstreamConfig{current.Upstream[0], current.ChatUpstream[0]} {
			got, _ := route.ResolveKeyModel("A", "fixture-key")
			if route.LogicalChannelUID != logical.LogicalChannelUID || got != step.want {
				t.Fatalf("unexpected reloaded mapping: %s != %s", got, step.want)
			}
		}
	}
}
