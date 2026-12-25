package autopilot

import (
	"math"
	"slices"
	"strings"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

// Only exact, native, independently verified bindings with simple explicit
// token pricing participate. Discovery of a model name alone is not verification.
func (r *SmartRouter) latencyRecheckCandidate(p *RequestProfile, ch scheduler.ChannelInfo, e channelScoreEntry, u *config.UpstreamConfig, caps map[string]config.UpstreamModelCapability, now time.Time, cfg config.AutopilotRoutingConfig) *scheduler.LatencyRecheckCandidate {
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
	key := ResolvePinnedAPIKey(u, ch.PinnedKeyIdentity)
	baseURL := latencyBaseURL(u, key)
	if key == "" || KeyHashFromAPIKey(key) != e.KeyHash || !slices.Contains(u.GetAllBaseURLs(), baseURL) || GenerateEndpointUID(e.ChannelUID, baseURL, e.KeyHash) != e.EndpointUID {
		return nil
	}
	if provider, ok := config.InferProviderIDFromBaseURL(baseURL); ok {
		if _, timed := cfg.CostOptimization.ProviderTimePricing[strings.ToLower(provider)]; timed {
			return nil
		}
	}
	for _, k := range u.APIKeyConfigs {
		if k.Key == key && (k.GroupMultiplier != nil || k.SourceSubscriptionUID != "" || k.ConsumptionPolicy == config.KeyConsumptionOpportunistic) {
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
