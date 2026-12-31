package autopilot

import (
	"encoding/json"
	"math"
	"strings"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

// GlobalKeyRequestAllowed excludes ingress types and explicit upstream state handles that cannot safely move.
func GlobalKeyRequestAllowed(kind scheduler.ChannelKind, operation string, body []byte) bool {
	switch kind {
	case scheduler.ChannelKindResponses, scheduler.ChannelKindMessages, scheduler.ChannelKindChat, scheduler.ChannelKindGemini:
	default:
		return false
	}
	if operation != "completion" {
		return false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) != nil || fields == nil {
		return false
	}
	for _, name := range []string{"previous_response_id", "conversation", "cachedContent", "cached_content", "background"} {
		switch string(fields[name]) {
		case "", "null", `""`, "false":
		default:
			return false
		}
	}
	return true
}

// GlobalKeyTextProfileEligible limits the first rollout to comparable text-only SSE.
func GlobalKeyTextProfileEligible(p *RequestProfile) bool {
	return p != nil && p.Streaming && p.Operation == "completion" && p.EstTokens > 0 && p.TaskClass != "" &&
		(p.ChannelKind == "chat" || p.ChannelKind == "responses") && !p.ToolUseNeed && !p.HasImage && !p.HasDocument
}

// attachGlobalKeys retains executable combinations alongside the legacy route list.
// A rejected row never appears in this list, even when legacy admission fails open.
func (r *SmartRouter) attachGlobalKeys(profile *RequestProfile, pref CostPreferenceMode, routes []scheduler.ChannelInfo, rows []scoredChannelEntry, upstreamFor func(scheduler.ChannelInfo) *config.UpstreamConfig, quality *routingQualityReader, cfg config.AutopilotRoutingConfig, now time.Time) {
	slots := make(map[scheduler.ChannelRouteKey]int)
	for i, ch := range routes {
		if ch.CollectGlobalKeys {
			slots[ch.Route.Key()] = i
		}
	}
	if len(slots) == 0 {
		return
	}
	weight := 0.0
	switch pref {
	case CostPrefBalanced:
		weight = 1.5
	case CostPrefQualityFirst:
		weight = 3.5
	}
	type identity struct {
		route           scheduler.ChannelRouteKey
		key, url, model string
	}
	policy := cfg.GlobalKeyLatencyScoring
	measure := weight != 0 && quality.latency != nil && policy.ObservesGlobalKeyLatency() && GlobalKeyTextProfileEligible(profile)
	apply := measure && serveLatency(policy, profile)
	effortPolicy := effortPolicyFor(cfg.ReasoningEffort)
	type pendingQuality struct {
		slot, index int
		id          LatencyIdentity
		probe       providerQualityEvidence
	}
	var pending []pendingQuality
	var samples map[LatencyIdentity][]latencySample
	seen := make(map[identity]bool)
	comparable := true
	model := ""
	for _, row := range rows {
		e := row.entry
		i, ok := slots[e.Route.Key()]
		if !ok || len(row.filterReasons) > 0 || e.relativePrice == nil || e.KeyIdentity == "" {
			continue
		}
		ch := &routes[i]
		u := upstreamFor(*ch)
		if u == nil {
			continue
		}
		key := ResolvePinnedAPIKey(u, e.KeyIdentity)
		if key == "" || KeyHashFromAPIKey(key) != e.KeyHash {
			continue
		}
		if model == "" {
			model = e.ModelID
		} else if !strings.EqualFold(model, e.ModelID) {
			comparable = false
		}
		bound := u.BoundBaseURLForKey(key)
		for _, url := range u.GetAllBaseURLs() {
			if bound != "" && bound != url {
				continue
			}
			id := identity{e.Route.Key(), e.KeyHash, url, e.ModelID}
			if seen[id] {
				continue
			}
			seen[id] = true
			adjustment := 0.0
			var probe providerQualityEvidence
			if weight != 0 && len(quality.channelProfiles(e.ChannelUID)) > 0 {
				mk := computeMetricsIdentityKey(url, key, scheduler.NormalizedMetricsServiceType(scheduler.ChannelKind(e.Route.Kind), u.ServiceType))
				probe = quality.exactProfile(e.ChannelUID, e.Route.Kind, mk, e.ModelID, now, true)
				if probe.known {
					adjustment = weight * math.Min(probe.confidence, 1) * (.5 - probe.score)
				}
			}
			endpoint := GenerateEndpointUID(u.ChannelUID, url, e.KeyHash)
			effort := string(effortPolicy.effectiveCandidateEffort(profile, e.Effort))
			if measure && (e.Route.Kind == "responses" && u.ServiceType == "responses" || e.Route.Kind == "chat" && u.ServiceType == "openai") {
				if id, _, ok := StreamingLatencyIdentity(profile, u.ChannelUID, e.Route.Kind, endpoint, e.KeyHash, e.ModelID, effort); ok {
					if samples == nil {
						samples = make(map[LatencyIdentity][]latencySample)
					}
					samples[id] = nil
					pending = append(pending, pendingQuality{i, len(ch.GlobalKeyCandidates), id, probe})
				}
			}
			ch.GlobalKeyCandidates = append(ch.GlobalKeyCandidates, scheduler.GlobalKeyCandidate{
				Route: e.Route.Key(), KeyIdentity: e.KeyIdentity, KeyHash: e.KeyHash, EndpointUID: endpoint, URL: url, Model: e.ModelID,
				Effort: effort, QuotaGroup: e.QuotaGroup, Price: *e.relativePrice, QualityAdjustment: adjustment, KeyOrder: e.KeyOrder,
			})
		}
	}
	if !comparable {
		for i := range routes {
			for j := range routes[i].GlobalKeyCandidates {
				routes[i].GlobalKeyCandidates[j].QualityAdjustment = 0
			}
		}
		return
	}
	if len(pending) == 0 {
		return
	}
	quality.snapshotLatency(samples)
	for _, row := range pending {
		est := quality.estimateVisibleText(samples[row.id], now, policy)
		if est.LatencyMs <= 0 || est.EffectiveWeight < policy.MinimumWeight() {
			continue
		}
		c := &routes[row.slot].GlobalKeyCandidates[row.index]
		change, ok := globalKeyVisibleQualityDelta(weight, row.probe, est)
		if !ok {
			continue
		}
		c.VisibleQuality = &scheduler.GlobalKeyVisibleQuality{
			Delta: change, FirstTextMs: est.LatencyMs, SampleWeight: est.EffectiveWeight, Applied: apply,
		}
	}
}

// Old totals and manual feedback have no trustworthy speed breakdown. Keep
// them unchanged. With no total, score just the 15% speed evidence vs neutral.
func globalKeyVisibleQualityDelta(weight float64, probe providerQualityEvidence, observed LatencyEstimate) (float64, bool) {
	speed := providerQualityLatencyScore(observed.LatencyMs)
	confidence := observed.EffectiveWeight / (observed.EffectiveWeight + latencyNeutralPrior)
	if !probe.known {
		return weight * providerQualitySpeedWeight * confidence * (.5 - speed), true
	}
	if probe.source != providerQualitySourceProbe || probe.probeDimensions == nil {
		return 0, false
	}
	// Remove the old speed contribution before substituting the confidence-
	// adjusted real speed on the same scale. All other terms stay unchanged.
	return weight * providerQualitySpeedWeight * (math.Min(probe.confidence, 1)*(probe.probeDimensions.Latency-.5) + confidence*(.5-speed)), true
}
