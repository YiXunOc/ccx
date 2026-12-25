package autopilot

import (
	"math"
	"slices"
	"strings"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/routingref"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/utils"
)

// latencyRecheckDecisionCache is local to one executeFilter decision; never share it
// across requests, since keys, bindings and eligibility can change between them.
type latencyRecheckDecisionCache struct {
	bindings map[latencyRecheckBindingKey]latencyRecheckBinding
	keys     map[routingref.Key]map[string]string
	configs  map[routingref.Key]map[string]latencyRecheckKeyConfig
	urls     map[routingref.Key]map[string]struct{}
}

type latencyRecheckKeyConfig struct {
	uid, boundURL string
	veto          bool
}

type latencyRecheckBindingKey struct {
	route    routingref.Key
	identity string
}

type latencyRecheckBinding struct {
	key, keyHash, baseURL string
	valid                 bool
}

func newLatencyRecheckDecisionCache() *latencyRecheckDecisionCache {
	return &latencyRecheckDecisionCache{
		bindings: make(map[latencyRecheckBindingKey]latencyRecheckBinding),
		keys:     make(map[routingref.Key]map[string]string),
		configs:  make(map[routingref.Key]map[string]latencyRecheckKeyConfig),
		urls:     make(map[routingref.Key]map[string]struct{}),
	}
}

func (c *latencyRecheckDecisionCache) resolve(u *config.UpstreamConfig, route routingref.Key, identity string) (latencyRecheckBinding, bool) {
	cacheKey := latencyRecheckBindingKey{route, identity}
	if binding, found := c.bindings[cacheKey]; found {
		return binding, binding.valid
	}
	binding := latencyRecheckBinding{}
	if identity == "" {
		c.bindings[cacheKey] = binding
		return binding, false
	}
	configs, found := c.configs[route]
	if !found {
		configs = make(map[string]latencyRecheckKeyConfig, len(u.APIKeyConfigs))
		for _, cfg := range u.APIKeyConfigs {
			key := cfg.Key
			if key == "" {
				continue
			}
			entry := configs[key]
			// BoundBaseURLForKey uses the first exact matching config; its
			// eligibility veto applies to every exact matching config.
			if _, exists := configs[key]; !exists && cfg.BaseURL != "" {
				entry.boundURL = utils.CanonicalBaseURL(cfg.BaseURL, u.ServiceType)
			}
			entry.veto = entry.veto || cfg.GroupMultiplier != nil || cfg.SourceSubscriptionUID != "" || cfg.ConsumptionPolicy == config.KeyConsumptionOpportunistic
			configs[key] = entry
		}
		// ResolvePinnedAPIKey normalizes config keys and uses the last
		// normalized KeyUID for each active API key.
		for _, cfg := range config.NormalizeAPIKeyConfigsForView(*u) {
			entry := configs[cfg.Key]
			entry.uid = strings.TrimSpace(cfg.KeyUID)
			configs[cfg.Key] = entry
		}
		c.configs[route] = configs
	}
	keys, found := c.keys[route]
	if !found {
		keys = make(map[string]string, len(u.APIKeys)*2)
		for _, raw := range u.APIKeys {
			key := strings.TrimSpace(raw)
			if key == "" {
				continue
			}
			entry := configs[key]
			if entry.uid != "" {
				if _, exists := keys[entry.uid]; !exists {
					keys[entry.uid] = key
				}
			}
			hashIdentity := "kh_" + KeyHashFromAPIKey(key)
			if _, exists := keys[hashIdentity]; !exists {
				keys[hashIdentity] = key
			}
		}
		c.keys[route] = keys
	}
	key := keys[strings.TrimSpace(identity)]
	if key == "" {
		c.bindings[cacheKey] = binding
		return binding, false
	}
	entry := configs[key]
	baseURL := entry.boundURL
	if baseURL == "" {
		baseURL = u.BaseURL
	}
	urls, found := c.urls[route]
	if !found {
		urls = make(map[string]struct{})
		for _, url := range u.GetAllBaseURLs() {
			urls[url] = struct{}{}
		}
		c.urls[route] = urls
	}
	if _, found := urls[baseURL]; !found || entry.veto {
		c.bindings[cacheKey] = binding
		return binding, false
	}
	binding = latencyRecheckBinding{key: key, keyHash: KeyHashFromAPIKey(key), baseURL: baseURL, valid: true}
	c.bindings[cacheKey] = binding
	return binding, true
}

// Only exact, native, independently verified bindings with simple explicit
// token pricing participate. Discovery of a model name alone is not verification.
func (r *SmartRouter) latencyRecheckCandidate(p *RequestProfile, ch scheduler.ChannelInfo, e channelScoreEntry, u *config.UpstreamConfig, caps map[string]config.UpstreamModelCapability, now time.Time, cfg config.AutopilotRoutingConfig, cache *latencyRecheckDecisionCache) *scheduler.LatencyRecheckCandidate {
	protocol := e.Route.Kind
	if cfg.LatencyRecheck == nil && protocol != "responses" {
		return nil
	}
	// Only enable serializers whose final wire shape is validated by the sender.
	if u == nil || !(protocol == "chat" && u.ServiceType == "openai" || protocol == "responses" && u.ServiceType == "responses") || e.ModelID != p.Model || u.ManualModel(p.Model) != "" || ch.OverflowRedirect || r.modelProfileStore == nil || r.latencyEstimator == nil || u.BaseURL == "" || u.CostMultiplier == nil || u.ChannelPaymentAmount != nil || u.ChannelCreditAmount != nil || config.IsVolcengineProvider(u) {
		return nil
	}
	if _, timed := cfg.CostOptimization.ProviderTimePricing[strings.ToLower(routingPricingProvider(u))]; timed {
		return nil
	}
	binding, ok := cache.resolve(u, e.Route.Key(), ch.PinnedKeyIdentity)
	if !ok || binding.keyHash != e.KeyHash || GenerateEndpointUID(e.ChannelUID, binding.baseURL, e.KeyHash) != e.EndpointUID {
		return nil
	}
	key, baseURL := binding.key, binding.baseURL
	if provider, ok := config.InferProviderIDFromBaseURL(baseURL); ok {
		if _, timed := cfg.CostOptimization.ProviderTimePricing[strings.ToLower(provider)]; timed {
			return nil
		}
	}
	id, _, ok := StreamingLatencyIdentity(p, e.ChannelUID, protocol, e.EndpointUID, e.KeyHash, e.ModelID, ch.PinnedEffort)
	if !ok {
		return nil
	}
	pricing := config.ResolveUpstreamCapability(e.ModelID, u, caps).Capability.Pricing
	if pricing == nil || len(pricing.Tiers) > 0 || pricing.Unit != "per_1m_tokens_usd" || !strings.EqualFold(pricing.Currency, "USD") || pricing.InputCacheMissPrice == nil || pricing.OutputPrice == nil {
		return nil
	}
	in, out, mul := *pricing.InputCacheMissPrice, *pricing.OutputPrice, *u.CostMultiplier
	if !(in > 0 && out > 0 && mul > 0) {
		return nil
	}
	// Reserve the full conservative estimate, even if the upstream attempt fails.
	cost := (in*8192 + out*256) * mul / 1e6
	if math.IsInf(cost, 0) || math.IsNaN(cost) {
		return nil
	}
	if pricing.InputCacheHitPrice != nil && *pricing.InputCacheHitPrice >= 0 {
		in = math.Min(in, *pricing.InputCacheHitPrice)
	}
	compare := (in*float64(p.EstTokens) + out*256) * mul / 1e6
	expected := (*pricing.InputCacheMissPrice*float64(p.EstTokens) + out*256) * mul / 1e6
	profile := r.modelProfileStore.Get(e.ChannelUID, protocol, metrics.GenerateMetricsIdentityKey(baseURL, key, u.ServiceType), e.ModelID)
	verified := profile != nil && profile.ProbeSuccess && (profile.Source == "capability_test" || profile.Source == "auto_probe")
	if !verified && r.profileStore != nil {
		if endpoint := r.profileStore.Get(e.EndpointUID); endpoint != nil {
			verified = endpoint.ProtocolDiscoverySource[protocol] == "protocol_model_probe" && slices.Contains(endpoint.ProtocolModels[protocol], e.ModelID)
		}
	}
	if !verified {
		return nil
	}
	r.latencyEstimator.mu.RLock()
	points := r.latencyEstimator.samples[id]
	r.latencyEstimator.mu.RUnlock()
	_, weight, last := r.latencyEstimator.recentForPolicy(points, now, cfg.LatencyScoring)
	return &scheduler.LatencyRecheckCandidate{Protocol: protocol, KeyIdentity: ch.PinnedKeyIdentity, SampleWeight: weight, EndpointUID: id.EndpointUID, KeyHash: id.KeyHash, Model: id.Model, Effort: ch.PinnedEffort, LastObserved: last, CostUSD: cost, ComparisonCostUSD: compare, ExpectedCostUSD: expected, Eligible: weight < cfg.LatencyScoring.MinimumWeight()}
}
func routingPricingProvider(upstream *config.UpstreamConfig) string {
	pricingProviderID := strings.TrimSpace(upstream.ProviderID)
	if pricingProviderID == "" {
		pricingProviderID, _ = config.InferProviderIDFromBaseURL(upstream.BaseURL)
	}
	if pricingProviderID == "" {
		for _, baseURL := range upstream.BaseURLs {
			if inferred, ok := config.InferProviderIDFromBaseURL(baseURL); ok {
				pricingProviderID = inferred
				break
			}
		}
	}
	return pricingProviderID
}
func latencyBaseURL(u *config.UpstreamConfig, key string) string {
	if bound := u.BoundBaseURLForKey(key); bound != "" {
		return bound
	}
	return u.BaseURL
}
