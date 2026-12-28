package config

import (
	"encoding/hex"
	"errors"
	"math"
	"strings"
)

// ChannelKeyRelativePriceUpdate targets a physical channel using the same key
// hash as its admin row. ComparePrevious distinguishes omitted from null.
type ChannelKeyRelativePriceUpdate struct {
	ChannelUID            string
	KeyHash               string
	RelativePrice         *float64
	ComparePrevious       bool
	PreviousRelativePrice *float64
}

var (
	ErrInvalidChannelKeyRelativePrice = errors.New("invalid channel key relative price update")
	ErrStaleChannelKeyRelativePrice   = errors.New("channel key or relative price changed; refresh and retry")
)

func validRelativePrice(price *float64) bool {
	return price == nil || (*price >= 0 && !math.IsInf(*price, 0))
}

// RelativePriceForKey reads routing metadata without enabling the legacy pool.
func (u *UpstreamConfig) RelativePriceForKey(key string) *float64 {
	for _, c := range u.APIKeyConfigs {
		if c.Key != "" && c.Key == key {
			return c.RelativePrice
		}
	}
	return nil
}

func (u *UpstreamConfig) HasUnpricedAPIKey() bool {
	for _, key := range u.APIKeys {
		if u.RelativePriceForKey(key) == nil {
			return true
		}
	}
	return false
}

// RelativePriceBounds derives the scale from configured credentials, not availability.
func (cfg *Config) RelativePriceBounds() (float64, float64) {
	lo, hi := math.Inf(1), 0.0
	add := func(p *float64) {
		if p != nil && validRelativePrice(p) {
			lo, hi = math.Min(lo, *p), math.Max(hi, *p)
		}
	}
	for _, member := range collectPhysicalChannelsForView(cfg) {
		u := member.channel
		for _, k := range u.APIKeys {
			add(u.RelativePriceForKey(k))
		}
		for _, k := range u.DisabledAPIKeys {
			if k.Config != nil && k.Config.RelativePrice != nil {
				add(k.Config.RelativePrice)
			} else {
				add(u.RelativePriceForKey(k.Key))
			}
		}
	}
	if math.IsInf(lo, 1) {
		return 0, 0
	}
	return lo, hi
}

func validateChannelKeyPrices(cfg *Config) error {
	for _, member := range collectPhysicalChannelsForView(cfg) {
		for _, kc := range member.channel.APIKeyConfigs {
			if !validRelativePrice(kc.RelativePrice) {
				return ErrInvalidChannelKeyRelativePrice
			}
		}
		for _, dk := range member.channel.DisabledAPIKeys {
			if dk.Config != nil && !validRelativePrice(dk.Config.RelativePrice) {
				return ErrInvalidChannelKeyRelativePrice
			}
		}
	}
	return nil
}

// discardDetachedChannelKeyPrices also handles legacy retained metadata from
// disk. Disabled snapshots are still configured credentials, unlike history.
func discardDetachedChannelKeyPrices(cfg *Config) bool {
	changed := false
	for _, member := range collectPhysicalChannelsForView(cfg) {
		route := member.channel
		for i := range route.APIKeyConfigs {
			kc := &route.APIKeyConfigs[i]
			if kc.RelativePrice == nil {
				continue
			}
			key := strings.TrimSpace(kc.Key)
			if key != "" && containsAPIKey(route.APIKeys, key) && !containsAPIKey(route.HistoricalAPIKeys, key) {
				continue
			}
			retained := false
			for _, disabled := range route.DisabledAPIKeys {
				if key != "" && key == strings.TrimSpace(disabled.Key) {
					retained = true
					break
				}
			}
			if !retained {
				kc.RelativePrice = nil
				changed = true
			}
		}
	}
	return changed
}

func equalRelativePrice(a, b *float64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// UpdateChannelKeyRelativePrices applies all items to one latest configuration
// snapshot. Manually paused keys remain writable. Historical keys are excluded
// even if legacy managed hydration projects them back into APIKeys.
func (cm *ConfigManager) UpdateChannelKeyRelativePrices(items []ChannelKeyRelativePriceUpdate) (int, error) {
	if len(items) == 0 {
		return 0, ErrInvalidChannelKeyRelativePrice
	}
	type target struct{ uid, hash string }
	seen := make(map[target]struct{}, len(items))
	for _, item := range items {
		_, hashErr := hex.DecodeString(item.KeyHash)
		if strings.TrimSpace(item.ChannelUID) == "" || len(item.KeyHash) != 16 || hashErr != nil || item.KeyHash != strings.ToLower(item.KeyHash) ||
			!validRelativePrice(item.RelativePrice) || (item.ComparePrevious && !validRelativePrice(item.PreviousRelativePrice)) {
			return 0, ErrInvalidChannelKeyRelativePrice
		}
		id := target{item.ChannelUID, item.KeyHash}
		if _, exists := seen[id]; exists {
			return 0, ErrInvalidChannelKeyRelativePrice
		}
		seen[id] = struct{}{}
	}

	cm.mu.Lock()
	next, err := cm.config.checkedDeepCopy()
	if err == nil {
		err = applyChannelKeyPrices(&next, items)
	}
	if err == nil {
		err = cm.saveConfigLocked(next)
	}
	if err != nil {
		cm.mu.Unlock()
		return 0, err
	}
	cm.fireConfigChangeCallbacks() // releases cm.mu after taking the committed snapshot
	return len(items), nil
}

func applyChannelKeyPrices(next *Config, items []ChannelKeyRelativePriceUpdate) error {
	routes := make(map[string]*UpstreamConfig)
	for _, member := range collectPhysicalChannelsForView(next) {
		uid := member.channel.ChannelUID
		if _, exists := routes[uid]; exists {
			routes[uid] = nil // ambiguous legacy UID: do not pick a route arbitrarily
		} else {
			routes[uid] = member.channel
		}
	}
	for _, item := range items {
		route := routes[item.ChannelUID]
		if route == nil {
			return ErrStaleChannelKeyRelativePrice
		}
		key := ""
		for _, candidate := range route.APIKeys {
			candidate = strings.TrimSpace(candidate)
			if candidate == "" || ChannelKeyHash(candidate) != item.KeyHash {
				continue
			}
			if key != "" {
				return ErrStaleChannelKeyRelativePrice
			}
			key = candidate
		}
		if key == "" || containsAPIKey(route.HistoricalAPIKeys, key) {
			return ErrStaleChannelKeyRelativePrice
		}
		var keyConfig *APIKeyConfig
		for i := range route.APIKeyConfigs {
			if strings.TrimSpace(route.APIKeyConfigs[i].Key) != key {
				continue
			}
			if keyConfig != nil {
				return ErrStaleChannelKeyRelativePrice
			}
			keyConfig = &route.APIKeyConfigs[i]
		}
		var previous *float64
		if keyConfig != nil {
			previous = keyConfig.RelativePrice
		}
		if item.ComparePrevious && !equalRelativePrice(previous, item.PreviousRelativePrice) {
			return ErrStaleChannelKeyRelativePrice
		}
		if keyConfig != nil {
			keyConfig.RelativePrice = cloneFloat64Value(item.RelativePrice)
		} else if item.RelativePrice != nil {
			route.APIKeyConfigs = append(route.APIKeyConfigs, APIKeyConfig{Key: key, RelativePrice: cloneFloat64Value(item.RelativePrice)})
		}
	}
	return nil
}

// preserveChannelKeyPrices carries the latest route-local price through an ordinary
// channel edit or a managed refresh. Those inputs may be snapshots taken before a
// price edit, so only the dedicated writer changes a retained key's price.
func preserveChannelKeyPrices(route *UpstreamConfig, previous []APIKeyConfig) {
	active := make(map[string]bool, len(route.APIKeys))
	for _, key := range route.APIKeys {
		active[strings.TrimSpace(key)] = true
	}
	disabled := make(map[string]bool, len(route.DisabledAPIKeys))
	// An omitted blacklisted key is not a deletion: refresh inputs are built
	// from APIKeys. Explicit delete handles both the retained and disabled copies.
	for _, dk := range route.DisabledAPIKeys {
		disabled[strings.TrimSpace(dk.Key)] = true
	}
	for i := range route.APIKeyConfigs {
		next := &route.APIKeyConfigs[i]
		next.RelativePrice = nil
		key := strings.TrimSpace(next.Key)
		if key == "" || (!active[key] && !disabled[key]) {
			continue
		}
		old := findExistingAPIKeyConfig(previous, *next)
		if old == nil || old.RelativePrice == nil {
			continue
		}
		// An old key still present alongside this one is not a rotation.
		if oldKey := strings.TrimSpace(old.Key); oldKey != key && (active[oldKey] || disabled[oldKey]) {
			continue
		}
		next.RelativePrice = cloneFloat64Value(old.RelativePrice)
	}
	// A full metadata replacement may omit a still-configured key entirely.
	for _, old := range previous {
		key := strings.TrimSpace(old.Key)
		if old.RelativePrice == nil || key == "" || (!active[key] && !disabled[key]) {
			continue
		}
		if !containsKeyConfigForPrice(route.APIKeyConfigs, key) {
			route.APIKeyConfigs = append(route.APIKeyConfigs, APIKeyConfig{Key: key, RelativePrice: cloneFloat64Value(old.RelativePrice)})
		}
	}
}

func containsKeyConfigForPrice(configs []APIKeyConfig, key string) bool {
	for _, cfg := range configs {
		if strings.TrimSpace(cfg.Key) == key {
			return true
		}
	}
	return false
}

// clearNewChannelKeyPrices prevents create or clone operations from seeding a
// route with a price before its key exists. Copy slices before stripping fields.
func clearNewChannelKeyPrices(route *UpstreamConfig) {
	route.APIKeyConfigs = append(route.APIKeyConfigs[:0:0], route.APIKeyConfigs...)
	for i := range route.APIKeyConfigs {
		route.APIKeyConfigs[i].RelativePrice = nil
	}
	route.DisabledAPIKeys = append(route.DisabledAPIKeys[:0:0], route.DisabledAPIKeys...)
	for i := range route.DisabledAPIKeys {
		if cfg := route.DisabledAPIKeys[i].Config; cfg != nil && cfg.RelativePrice != nil {
			copy := *cfg
			copy.RelativePrice = nil
			route.DisabledAPIKeys[i].Config = &copy
		}
	}
}

// clearRelativePriceForKey is called by permanent key deletion, not by pause or
// blacklist. Other retained config and historical metrics identities are untouched.
func clearRelativePriceForKey(route *UpstreamConfig, key string) {
	key = strings.TrimSpace(key)
	for i := range route.APIKeyConfigs {
		if strings.TrimSpace(route.APIKeyConfigs[i].Key) == key {
			route.APIKeyConfigs[i].RelativePrice = nil
		}
	}
	for i := range route.DisabledAPIKeys {
		if dk := &route.DisabledAPIKeys[i]; strings.TrimSpace(dk.Key) == key && dk.Config != nil {
			dk.Config.RelativePrice = nil
		}
	}
}
