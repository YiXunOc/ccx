package common

import (
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/keypool"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/warmup"
	"github.com/gin-gonic/gin"
)

// NextCompactKey preserves compact's existing transport and recovery gates.
// Sort a request-local view; never mutate the configured order.
func NextCompactKey(c *gin.Context, cm *config.ConfigManager, route scheduler.ChannelRouteRef, upstream *config.UpstreamConfig, failed map[string]bool, target string, source ...string) (string, error) {
	cfg := cm.GetAutopilotRouting()
	profile, _ := autopilot.RequestProfileFromContext(c.Request.Context())
	mode := autopilot.ManualOrderPreference(cfg, &profile)
	kind := scheduler.ChannelKind(route.Kind)
	if mode == "" {
		return cm.GetNextAPIKey(upstream, failed, ChannelAPIType(kind))
	}
	var policy *autopilot.EndpointAttemptPolicy
	if mode == autopilot.CostPrefBalanced && endpointPolicyProviderHook != nil {
		policy = endpointPolicyProviderHook(c, target, upstream)
	}
	var keys []string
	var items []autopilot.ManualOrderItem
	for i, key := range upstream.APIKeys {
		if failed[key] {
			continue
		}
		model := target
		if len(source) != 0 {
			model, _ = upstream.ResolveKeyModel(source[0], key)
		}
		item := autopilot.ManualOrderItem{Cost: i, Model: model}
		if policy != nil && policy.ManualOrderQuality != nil {
			url := upstream.BoundBaseURLForKey(key)
			if url == "" {
				url = upstream.BaseURL
			}
			item.Quality, item.QualityKnown = policy.ManualOrderQuality(upstream.ChannelUID, route.Kind, url, key, scheduler.NormalizedMetricsServiceType(kind, upstream.ServiceType), model)
		}
		keys = append(keys, key)
		items = append(items, item)
	}
	view := *upstream
	view.APIKeys = make([]string, 0, len(keys))
	for _, i := range autopilot.ManualOrderIndices(mode, items) {
		view.APIKeys = append(view.APIKeys, keys[i])
	}
	return cm.GetNextAPIKey(&view, failed, ChannelAPIType(kind))
}

type orderedUpstreamAttempt struct {
	url   warmup.URLLatencyResult
	key   string
	index int
}

func planManualOrderAttempts(c *gin.Context, urls []warmup.URLLatencyResult, upstream *config.UpstreamConfig, model, apiType string, kind scheduler.ChannelKind, index int, mode autopilot.CostPreferenceMode, policy *autopilot.EndpointAttemptPolicy, cm *config.ConfigManager, sched *scheduler.ChannelScheduler, mm *metrics.MetricsManager, service string, circuit keypool.ModelCircuitChecker, source ...string) []orderedUpstreamAttempt {
	candidates := keypool.CandidatesForModelWeighted(upstream, nil, model, circuit, nil, source...)
	normal := make([][]orderedUpstreamAttempt, len(candidates))
	deferred := make([][]orderedUpstreamAttempt, len(candidates))
	items := make([]autopilot.ManualOrderItem, len(candidates))
	for i, k := range candidates {
		target := model
		if len(source) != 0 {
			target, _ = upstream.ResolveKeyModel(source[0], k.APIKey)
		}
		items[i] = autopilot.ManualOrderItem{Cost: k.Index, Model: target}
	}
	now := time.Now()
	for _, u := range urls {
		keys := make([]string, 0, len(candidates))
		indices := make(map[string]int, len(candidates))
		for i, k := range candidates {
			if bound := upstream.BoundBaseURLForKey(k.APIKey); bound != "" && bound != u.URL {
				continue
			}
			if mm.GetKeyCircuitState(u.URL, k.APIKey, service) == metrics.CircuitStateOpen {
				continue
			}
			keys = append(keys, k.APIKey)
			indices[k.APIKey] = i
		}
		for _, key := range callPolicyFilterKeyBindings(policy, upstream.ChannelUID, u.URL, keys, apiType, c) {
			i, ok := indices[key]
			if !ok {
				continue
			}
			k := candidates[i]
			a := orderedUpstreamAttempt{url: u, key: key, index: k.Index}
			cfg := keypool.ConfigForCandidate(*upstream, k.Config)
			delay, _, _ := sched.ShouldDeferForRateLimit(kind, index, k.Scope, cfg, now)
			if delay || (cm.IsKeyFailed(key, apiType) && !keypool.HasEffectiveConfig(upstream)) {
				deferred[i] = append(deferred[i], a)
				continue
			}
			normal[i] = append(normal[i], a)
		}
	}
	appendTier := func(out []orderedUpstreamAttempt, tier [][]orderedUpstreamAttempt) []orderedUpstreamAttempt {
		var eligible []autopilot.ManualOrderItem
		var groups [][]orderedUpstreamAttempt
		for i, attempts := range tier {
			if len(attempts) == 0 {
				continue
			}
			item := items[i]
			if mode == autopilot.CostPrefBalanced && policy != nil && policy.ManualOrderQuality != nil {
				a := attempts[0]
				item.Quality, item.QualityKnown = policy.ManualOrderQuality(upstream.ChannelUID, string(kind), a.url.URL, a.key, service, item.Model)
			}
			eligible = append(eligible, item)
			groups = append(groups, attempts)
		}
		for _, i := range autopilot.ManualOrderIndices(mode, eligible) {
			out = append(out, groups[i]...)
		}
		return out
	}
	return appendTier(appendTier(nil, normal), deferred)
}

func orderedKeySelection(upstream *config.UpstreamConfig, failed map[string]bool, failedGroups map[string]bool, model, key string, circuit keypool.ModelCircuitChecker, source ...string) (keypool.Selection, bool) {
	for _, cand := range keypool.CandidatesForModelWeighted(upstream, failed, model, circuit, nil, source...) {
		if cand.APIKey != key || (cand.QuotaGroup != "" && failedGroups[cand.QuotaGroup]) {
			continue
		}
		// Preserve the raw-Key path's limiter semantics.
		if !keypool.HasEffectiveConfig(upstream) {
			return keypool.Selection{APIKey: key}, true
		}
		return keypool.Selection{APIKey: key, KeyUID: cand.KeyUID, CredentialID: cand.Scope, CredentialName: cand.Config.Name, QuotaGroup: cand.QuotaGroup, LimiterScope: cand.Scope, Config: cand.Config}, true
	}
	return keypool.Selection{}, false
}
