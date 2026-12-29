package common

import (
	"net/http"
	"strings"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/keypool"
	"github.com/BenedictKing/ccx/internal/providers"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// Rebuild only the native non-streaming payload for the candidate with prior
// cache evidence. Do not call the sender or touch the live request context.
func previewGlobalCacheBody(c *gin.Context, body []byte, ingressModel string, cm *config.ConfigManager, upstream *config.UpstreamConfig, candidate scheduler.GlobalKeyCandidate) (digest [32]byte, ok bool) {
	const kind = scheduler.ChannelKindResponses
	upstream = config.RuntimeUpstreamForAutoManagedProvider(upstream)
	if upstream == nil || upstream.ServiceType != "responses" || upstream.ChannelUID != candidate.Route.ChannelUID ||
		!strings.HasSuffix(c.Request.URL.Path, "/responses") || len(body) == 0 || len(body) > maxGlobalCacheBody {
		return digest, false
	}
	key := autopilot.ResolvePinnedAPIKey(upstream, candidate.KeyIdentity)
	model, scope := upstream.ResolveKeyModel(ingressModel, key)
	if model == "" || model != candidate.Model {
		return digest, false
	}
	if key == "" || !keypool.IsModelAvailableForKey(upstream, key, model) ||
		upstream.IsKeyModelDisabledNow(key, model, time.Now()) || upstream.IsAPIKeyGroupModelDisabled(key, model) ||
		autopilot.KeyHashFromAPIKey(key) != candidate.KeyHash ||
		autopilot.GenerateEndpointUID(upstream.ChannelUID, candidate.URL, candidate.KeyHash) != candidate.EndpointUID {
		return digest, false
	}
	if bound := upstream.BoundBaseURLForKey(key); bound != "" && bound != candidate.URL {
		return digest, false
	}
	if model != ingressModel {
		if manualModelAvailable != nil && !manualModelAvailable(upstream.ChannelUID, candidate.URL, key, model) {
			return digest, false
		}
		body = providers.StripCodexBudgetRemindersFromResponsesBody(body)
	}
	if limit := resolveHistoricalImageTurnLimit(upstream); limit > 0 {
		body, _ = StripHistoricalImages(body, limit)
	}
	var err error
	manualTarget := ""
	if scope != "" {
		manualTarget = model
	}
	body, err = prepareAttemptModelBody(nil, body, kind, "", upstream, manualTarget, model, cm)
	if err != nil {
		return digest, false
	}
	var target *autopilot.ResolvedRouteTarget
	if scope == "" && endpointPolicyProviderHook != nil {
		// Use only the resolver on a fresh policy. Sorting/filtering can record traces.
		preview := &gin.Context{Request: &http.Request{URL: c.Request.URL}}
		preview.Request = preview.Request.WithContext(ContextWithRequestModelConstraint(c.Request.Context(), model))
		policy := newAttemptEndpointPolicy(preview, model, upstream)
		target, _ = resolveAttemptEndpointTarget(policy, upstream.ChannelUID, candidate.URL, key, candidate.EndpointUID)
		if target != nil && target.Model != "" {
			if target.Model != model {
				return digest, false
			}
			if attemptTargetRejectsTools(body, upstream, kind, candidate.KeyHash, model) {
				return digest, false
			}
			target = resolveAttemptEffort(target, model, candidate.Effort)
			var rewritten bool
			body, rewritten = atomicModelRewrite(body, target)
			if !rewritten {
				return digest, false
			}
		} else {
			target = nil
		}
	}
	target = resolveAttemptEffort(target, model, candidate.Effort)
	if attemptTargetRejectsTools(body, upstream, kind, candidate.KeyHash, model) {
		return digest, false
	}
	if state, exists := channelCompatCache.Trait(upstream.ChannelUID, candidate.KeyHash, model, config.TraitRequiresStream); exists && state.Enabled {
		return digest, false
	}
	body, _ = DeduplicateTotalTokensSystemBlocks(nil, body, false, "")
	body = applyAttemptParamLimits(nil, body, kind, "", upstream, key, model, cm)
	view := upstream.Clone()
	view.BaseURL = candidate.URL
	body = applyAttemptLearnedCompatibility(nil, body, "", view, key, model)
	wire, err := (&providers.ResponsesProvider{}).PreviewNativeResponsesBody(body, view)
	if err != nil {
		return digest, false
	}
	if mapped := manualTarget; mapped != "" {
		wire, err = prepareManualAttemptBody(wire, mapped)
		if err != nil {
			return digest, false
		}
	}
	if rewritten, changed := rewriteOutboundEffort(wire, target, view, kind); changed {
		wire = rewritten
	}
	if gjson.GetBytes(wire, "model").String() != model || gjson.GetBytes(wire, "stream").Bool() {
		return digest, false
	}
	return globalCacheDigest(wire)
}
