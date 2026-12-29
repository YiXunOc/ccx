package config

import (
	"fmt"
	"maps"
)

// ResolveKeyModel maps the immutable source once, without interpreting the target as an alias.
func (u *UpstreamConfig) ResolveKeyModel(source, key string) (target, scope string) {
	if u != nil && key != "" {
		for _, kc := range u.APIKeyConfigs {
			if kc.Key == key {
				if v, ok := kc.ModelMapping[source]; ok && v != "" {
					target = v
				}
			}
		}
		if target != "" {
			return target, "key"
		}
	}
	if target = u.ManualModel(source); target != "" {
		return target, "channel"
	}
	return source, ""
}

func (u *UpstreamConfig) HasKeyModelMapping(source string) bool {
	if u != nil && source != "" {
		for _, kc := range u.APIKeyConfigs {
			if kc.ModelMapping[source] != "" && containsAPIKey(u.APIKeys, kc.Key) {
				return true
			}
		}
	}
	return false
}

func validateKeyModelMappings(configs []APIKeyConfig) error {
	for _, kc := range configs {
		if err := validateChannelModelMapping(kc.ModelMapping); err != nil {
			return fmt.Errorf("invalid Key model mapping: %w", err)
		}
	}
	return nil
}

func validateConfigKeyModelMappings(cfg *Config) error {
	for _, kind := range orderedChannelKinds() {
		for _, route := range *ChannelKindRegistry[kind].SliceRef(cfg) {
			if err := validateKeyModelMappings(route.APIKeyConfigs); err != nil {
				return err
			}
			for _, disabled := range route.DisabledAPIKeys {
				if disabled.Config != nil {
					if err := validateKeyModelMappings([]APIKeyConfig{*disabled.Config}); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// Preserve explicitly omitted metadata on rebuilds; an explicitly empty map is a clear.
func preserveKeyModelMappings(up *UpstreamConfig, previous []APIKeyConfig) {
	for i := range up.APIKeyConfigs {
		next := &up.APIKeyConfigs[i]
		if next.Key != "" && !containsAPIKey(up.APIKeys, next.Key) {
			activeOrSuspended := false
			for _, dk := range up.DisabledAPIKeys {
				if dk.Key == next.Key {
					activeOrSuspended = true
					break
				}
			}
			if !activeOrSuspended {
				next.ModelMapping = nil
			}
			continue
		}
		if next.ModelMapping != nil || next.Key == "" {
			continue
		}
		old := findExistingAPIKeyConfig(previous, *next)
		if old != nil && (old.Key == next.Key || !containsAPIKey(up.APIKeys, old.Key)) {
			next.ModelMapping = cloneStringMap(old.ModelMapping)
		}
	}
	for _, old := range previous {
		if len(old.ModelMapping) != 0 && containsAPIKey(up.APIKeys, old.Key) && !containsKeyConfigForPrice(up.APIKeyConfigs, old.Key) {
			up.APIKeyConfigs = append(up.APIKeyConfigs, APIKeyConfig{Key: old.Key, KeyUID: old.KeyUID, CredentialUID: old.CredentialUID, ModelMapping: cloneStringMap(old.ModelMapping)})
		}
	}
}

func clearKeyModelMapping(up *UpstreamConfig, key string) {
	for i := range up.APIKeyConfigs {
		if up.APIKeyConfigs[i].Key == key {
			up.APIKeyConfigs[i].ModelMapping = nil
		}
	}
}

func (cm *ConfigManager) syncKeyModelMappingsAcrossLogicalGroupLocked(up *UpstreamConfig, updates []APIKeyConfig) {
	if up.LogicalChannelUID == "" {
		return
	}
	for _, change := range updates {
		if change.ModelMapping == nil {
			continue
		}
		source := findExistingAPIKeyConfig(up.APIKeyConfigs, change)
		if source == nil {
			continue
		}
		for _, kind := range orderedChannelKinds() {
			channels := ChannelKindRegistry[kind].SliceRef(&cm.config)
			for i := range *channels {
				sibling := &(*channels)[i]
				if sibling == up || sibling.LogicalChannelUID != up.LogicalChannelUID {
					continue
				}
				applySharedKeyModelMapping(sibling, *source)
			}
		}
	}
}

func applySharedKeyModelMapping(up *UpstreamConfig, source APIKeyConfig) bool {
	target := findExistingAPIKeyConfig(up.APIKeyConfigs, source)
	if target != nil && containsAPIKey(up.APIKeys, target.Key) {
		if maps.Equal(target.ModelMapping, source.ModelMapping) {
			return false
		}
		target.ModelMapping = cloneStringMap(source.ModelMapping)
		return true
	}
	for i := range up.DisabledAPIKeys {
		dk := &up.DisabledAPIKeys[i]
		if dk.Key != source.Key && (dk.Config == nil || findExistingAPIKeyConfig([]APIKeyConfig{*dk.Config}, source) == nil) {
			continue
		}
		if dk.Config == nil {
			dk.Config = &APIKeyConfig{Key: dk.Key}
		}
		if maps.Equal(dk.Config.ModelMapping, source.ModelMapping) {
			return false
		}
		replacement := cloneAPIKeyConfig(*dk.Config)
		replacement.ModelMapping = cloneStringMap(source.ModelMapping)
		dk.Config = &replacement
		if target != nil {
			target.ModelMapping = cloneStringMap(source.ModelMapping)
		}
		return true
	}
	if len(source.ModelMapping) != 0 && containsAPIKey(up.APIKeys, source.Key) {
		up.APIKeyConfigs = append(up.APIKeyConfigs, APIKeyConfig{Key: source.Key, KeyUID: source.KeyUID, CredentialUID: source.CredentialUID, ModelMapping: cloneStringMap(source.ModelMapping)})
		return true
	}
	return false
}

// Rehydrate newly added protocol members and manually edited persisted snapshots.
// Explicit writes have already updated all siblings atomically, including clears.
func convergeKeyModelMappings(cfg *Config) bool {
	groups := make(map[string][]*UpstreamConfig)
	for _, kind := range orderedChannelKinds() {
		routes := ChannelKindRegistry[kind].SliceRef(cfg)
		for i := range *routes {
			up := &(*routes)[i]
			if up.LogicalChannelUID != "" {
				groups[up.LogicalChannelUID] = append(groups[up.LogicalChannelUID], up)
			}
		}
	}
	changed := false
	for _, routes := range groups {
		if len(routes) < 2 {
			continue
		}
		for _, source := range routes {
			for _, key := range source.APIKeyConfigs {
				if key.ModelMapping == nil || !containsAPIKey(source.APIKeys, key.Key) {
					continue
				}
				for _, target := range routes {
					if target != source && applySharedKeyModelMapping(target, key) {
						changed = true
					}
				}
			}
		}
	}
	return changed
}
