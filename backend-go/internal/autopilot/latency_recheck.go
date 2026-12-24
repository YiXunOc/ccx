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
func (r *SmartRouter) latencyRecheckCandidate(p *RequestProfile, ch scheduler.ChannelInfo, e channelScoreEntry, u *config.UpstreamConfig, caps map[string]config.UpstreamModelCapability, now time.Time) *scheduler.LatencyRecheckCandidate {
	const protocol = "responses"
	if u == nil || e.Route.Kind != protocol || u.ServiceType != protocol || e.ModelID != p.Model || u.ManualModel(p.Model) != "" || ch.OverflowRedirect || r.modelProfileStore == nil || r.latencyEstimator == nil || u.BaseURL == "" || u.CostMultiplier == nil || u.ChannelPaymentAmount != nil || u.ChannelCreditAmount != nil || config.IsVolcengineProvider(u) {
		return nil
	}
	if r.configManager.GetAutopilotRouting().CostOptimization.ProviderTimePricing != nil {
		return nil
	}
	key := ResolvePinnedAPIKey(u, ch.PinnedKeyIdentity)
	if key == "" || KeyHashFromAPIKey(key) != e.KeyHash || (u.BoundBaseURLForKey(key) != "" && u.BoundBaseURLForKey(key) != u.BaseURL) {
		return nil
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
	profile := r.modelProfileStore.Get(e.ChannelUID, protocol, metrics.GenerateMetricsIdentityKey(u.BaseURL, key, protocol), e.ModelID)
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
	_, weight, last := r.latencyEstimator.recentContentEstimate(r.latencyEstimator.samples[id], now)
	r.latencyEstimator.mu.RUnlock()
	return &scheduler.LatencyRecheckCandidate{EndpointUID: id.EndpointUID, KeyHash: id.KeyHash, Model: id.Model, Effort: ch.PinnedEffort, LastObserved: last, CostUSD: cost, ComparisonCostUSD: compare, ExpectedCostUSD: expected, Eligible: weight < 5}
}
