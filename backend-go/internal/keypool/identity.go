package keypool

import (
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"strings"
)

func ResolveKeyIdentity(upstream *config.UpstreamConfig, keyIdentity string) string {
	if upstream == nil || keyIdentity == "" {
		return ""
	}
	uid := strings.TrimSpace(keyIdentity)
	configs := config.NormalizeAPIKeyConfigsForView(*upstream)
	byKey := make(map[string]config.APIKeyConfig, len(configs))
	for _, cfg := range configs {
		byKey[cfg.Key] = cfg
	}
	for _, key := range upstream.APIKeys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		cfg := byKey[key]
		if strings.TrimSpace(cfg.KeyUID) == uid || "kh_"+metrics.ModelCircuitKeyHash(key) == uid {
			return key
		}
	}
	return ""
}
