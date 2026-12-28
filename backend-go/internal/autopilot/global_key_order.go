package autopilot

import (
	"encoding/json"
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

// attachGlobalKeys retains executable combinations alongside the legacy route list.
// A rejected row never appears in this list, even when legacy admission fails open.
func (r *SmartRouter) attachGlobalKeys(profile *RequestProfile, pref CostPreferenceMode, routes []scheduler.ChannelInfo, rows []scoredChannelEntry, upstreamFor func(scheduler.ChannelInfo) *config.UpstreamConfig) {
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
	profiles := make(map[string][]ModelProfile)
	type identity struct {
		route           scheduler.ChannelRouteKey
		key, url, model string
	}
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
			if weight != 0 && r.modelProfileStore != nil {
				records, loaded := profiles[e.ChannelUID]
				if !loaded {
					records = r.modelProfileStore.ListActiveByChannel(e.ChannelUID)
					profiles[e.ChannelUID] = records
				}
				mk := computeMetricsIdentityKey(url, key, scheduler.NormalizedMetricsServiceType(scheduler.ChannelKind(e.Route.Kind), u.ServiceType))
				for i := range records {
					p := &records[i]
					if p.ChannelKind != e.Route.Kind || p.LastProbeAt.IsZero() || r.currentTime().Sub(p.LastProbeAt) > 7*24*time.Hour {
						continue
					}
					if q, ok := ManualOrderQuality(records[i:i+1], e.ModelID, mk); ok {
						confidence := p.ProviderQualityConfidence
						if confidence > 1 {
							confidence = 1
						}
						adjustment = weight * confidence * (.5 - q)
						break
					}
				}
			}
			ch.GlobalKeyCandidates = append(ch.GlobalKeyCandidates, scheduler.GlobalKeyCandidate{
				Route: e.Route.Key(), KeyIdentity: e.KeyIdentity, KeyHash: e.KeyHash, EndpointUID: GenerateEndpointUID(u.ChannelUID, url, e.KeyHash), URL: url, Model: e.ModelID,
				Effort: string(effortPolicyFor(r.routingSnapshot().ReasoningEffort).effectiveCandidateEffort(profile, e.Effort)), QuotaGroup: e.QuotaGroup, Price: *e.relativePrice, QualityAdjustment: adjustment, KeyOrder: e.KeyOrder,
			})
		}
	}
	if !comparable {
		for i := range routes {
			for j := range routes[i].GlobalKeyCandidates {
				routes[i].GlobalKeyCandidates[j].QualityAdjustment = 0
			}
		}
	}
}
