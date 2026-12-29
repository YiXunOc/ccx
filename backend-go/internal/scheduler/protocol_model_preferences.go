package scheduler

import (
	"context"
	"sort"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/keypool"
)

// AllowsExecutionModel rechecks the requested and actual model against protocol bindings.
func (s *ChannelScheduler) AllowsExecutionModel(route ChannelRouteRef, source, target string) bool {
	cfg := s.configManager.GetConfig()
	return protocolPreferenceAllows(&cfg, route, source, target)
}

// The binding and route identity always come from the same request snapshot.
func upstreamForProtocolPreference(cfg *config.Config, route ChannelRouteRef) *config.UpstreamConfig {
	var upstreams []config.UpstreamConfig
	switch ChannelKind(route.Kind) {
	case ChannelKindMessages:
		upstreams = cfg.Upstream
	case ChannelKindChat:
		upstreams = cfg.ChatUpstream
	case ChannelKindResponses:
		upstreams = cfg.ResponsesUpstream
	case ChannelKindGemini:
		upstreams = cfg.GeminiUpstream
	case ChannelKindImages:
		upstreams = cfg.ImagesUpstream
	case ChannelKindVectors:
		upstreams = cfg.VectorsUpstream
	}
	for i, u := range upstreams {
		if (route.ChannelUID != "" && route.ChannelUID != u.ChannelUID) || (route.ChannelUID == "" && route.Index != i) {
			continue
		}
		return &upstreams[i]
	}
	return nil
}

func protocolPreferenceAllows(cfg *config.Config, route ChannelRouteRef, requestModel, actualModel string) bool {
	u := upstreamForProtocolPreference(cfg, route)
	if u == nil {
		return false
	}
	if actualModel == "" {
		actualModel = requestModel
	}
	for _, model := range []string{requestModel, actualModel} {
		bound := cfg.ProtocolsForLogicalModel(u.LogicalChannelUID, model)
		if len(bound) > 0 && !stringListContains(bound, route.Kind) {
			return false
		}
	}
	return true
}

// derivedCandidateModel uses the same checks at candidate construction and
// at the final guard. A fallback source never inherits an earlier target.
func (s *ChannelScheduler) derivedCandidateModel(ctx context.Context, cfg *config.Config, route ChannelRouteRef, upstream *config.UpstreamConfig, sources CandidateRequestModels) (string, string, bool) {
	for _, source := range sources(upstream) {
		if target, ok := s.derivedModelTarget(ctx, cfg, route, upstream, source); ok {
			return source, target, true
		}
	}
	return "", "", false
}

// AdmitsDerivedModel rechecks a derived source before compact fallback, which
// may execute a different model than the preferred source selected earlier.
func (s *ChannelScheduler) AdmitsDerivedModel(ctx context.Context, route ChannelRouteRef, upstream *config.UpstreamConfig, source string) bool {
	cfg := s.configManager.GetConfig()
	_, ok := s.derivedModelTarget(ctx, &cfg, route, upstream, source)
	return ok
}

// KeyModelProtocolAllowed checks a concrete source/target pair without imposing a new route.
func KeyModelProtocolAllowed(cfg *config.Config, route ChannelRouteRef, source, target string) bool {
	return protocolPreferenceAllows(cfg, route, source, target)
}

func keyModelProtocolTarget(cfg *config.Config, route ChannelRouteRef, upstream *config.UpstreamConfig, source string) (string, bool) {
	for _, key := range keypool.CandidatesForModelWeighted(upstream, nil, source, nil, nil, source) {
		target, _ := upstream.ResolveKeyModel(source, key.APIKey)
		if protocolPreferenceAllows(cfg, route, source, target) {
			return target, true
		}
	}
	return "", false
}

func (s *ChannelScheduler) derivedModelTarget(ctx context.Context, cfg *config.Config, route ChannelRouteRef, upstream *config.UpstreamConfig, source string) (string, bool) {
	if upstream.HasKeyModelMapping(source) {
		if supported, _ := upstream.ExplainModelSupport(source); !supported {
			return "", false
		}
		return keyModelProtocolTarget(cfg, route, upstream, source)
	}
	supported, actual, _ := s.resolveModelSupportWithActual(ctx, ChannelKind(route.Kind), upstream, source)
	if actual == "" {
		actual = source
	}
	return actual, supported && protocolPreferenceAllows(cfg, route, source, actual) && len(keypool.CandidatesForModel(upstream, nil, actual)) > 0
}

func (ch ChannelInfo) modelSource(ingress string) string {
	if ch.requestModel != "" {
		return ch.requestModel
	}
	return ingress
}

func filterProtocolPreferences(cfg *config.Config, channels []ChannelInfo, kind ChannelKind, model string) []ChannelInfo {
	out := make([]ChannelInfo, 0, len(channels))
	for _, ch := range channels {
		route := normalizedChannelRoute(ch, kind)
		if upstream := upstreamForProtocolPreference(cfg, route); upstream.HasKeyModelMapping(ch.modelSource(model)) {
			if _, ok := keyModelProtocolTarget(cfg, route, upstream, ch.modelSource(model)); ok {
				out = append(out, ch)
			}
			continue
		}
		if protocolPreferenceAllows(cfg, route, ch.modelSource(model), ch.ActualModel) {
			out = append(out, ch)
		}
	}
	return out
}

// Add only explicitly bound siblings, never unrelated account routes. Conversion
// support remains the existing chat/responses execution boundary; each supported
// client protocol can use it when the corresponding handler conversion exists.
func (s *ChannelScheduler) addBoundProtocolCandidates(ctx context.Context, cfg *config.Config, kind ChannelKind, model string, channels []ChannelInfo, trace *SelectionTrace) []ChannelInfo {
	switch kind {
	case ChannelKindMessages, ChannelKindChat, ChannelKindResponses:
	default:
		return channels
	}
	seen := map[ChannelRouteKey]bool{}
	for _, ch := range channels {
		seen[ch.Route.Key()] = true
	}
	for _, target := range []ChannelKind{ChannelKindMessages, ChannelKindChat, ChannelKindResponses} {
		if target == kind {
			continue
		}
		for _, ch := range s.getActiveChannelsWithTrace(ctx, target, model, trace, cfg) {
			var us []config.UpstreamConfig
			if target == ChannelKindMessages {
				us = cfg.Upstream
			} else if target == ChannelKindChat {
				us = cfg.ChatUpstream
			} else {
				us = cfg.ResponsesUpstream
			}
			if ch.Index < 0 || ch.Index >= len(us) {
				continue
			}
			u := &us[ch.Index]
			source := ch.modelSource(model)
			actual := ch.ActualModel
			if actual == "" {
				actual = source
			}
			bound := stringListContains(cfg.ProtocolsForLogicalModel(u.LogicalChannelUID, actual), string(target)) ||
				stringListContains(cfg.ProtocolsForLogicalModel(u.LogicalChannelUID, source), string(target))
			if !bound || !protocolPreferenceAllows(cfg, ch.Route, source, actual) || seen[ch.Route.Key()] || ch.Status != "active" || !channelHasSelectableKey(u) {
				continue
			}
			if supported, _ := s.resolveModelSupport(ctx, target, u, source); !supported {
				continue
			}
			ch.ActualModel = actual
			ch.ProtocolFidelity = "converted"
			channels = append(channels, ch)
			seen[ch.Route.Key()] = true
		}
	}
	// 联邦候选追加后重新按统一优先级排序，避免低优先级原生渠道压过高优先级转换渠道。
	sort.SliceStable(channels, func(i, j int) bool {
		return channels[i].Priority < channels[j].Priority
	})
	return channels
}
