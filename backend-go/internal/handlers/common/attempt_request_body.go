package common

import (
	"fmt"
	"log"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
)

// A nil observation context applies the same transforms without logging,
// mutating the live Gin request, or updating compatibility counters/TTLs.
func prepareAttemptModelBody(c *gin.Context, body []byte, kind scheduler.ChannelKind, apiType string, upstream *config.UpstreamConfig, ingressModel, model string, cm *config.ConfigManager) ([]byte, error) {
	if cap := config.ResolveUpstreamCapability(model, upstream, cm.UpstreamModelCapabilitiesSnapshot()); cap.Capability.MaxOutputTokens > 0 {
		if clamped, changed := clampMaxTokensInBody(body, kind, cap.Capability.MaxOutputTokens); changed {
			body = clamped
			if c != nil {
				RequestLogf(c, "[%s-Clamp] max_tokens 超过模型 %q 上限 %d，已下调", apiType, cap.ActualModel, cap.Capability.MaxOutputTokens)
			}
		}
	}
	if target := upstream.ManualModel(ingressModel); target != "" {
		rewritten, err := prepareManualAttemptBody(body, target)
		if err != nil {
			return nil, fmt.Errorf("manual mapping request body rewrite failed: %w", err)
		}
		body = rewritten
	}
	return body, nil
}

func applyAttemptParamLimits(c *gin.Context, body []byte, kind scheduler.ChannelKind, apiType string, upstream *config.UpstreamConfig, apiKey, model string, cm *config.ConfigManager) []byte {
	changedBody := false
	if cap := config.ResolveUpstreamCapability(model, upstream, cm.UpstreamModelCapabilitiesSnapshot()); cap.Capability.ParamConstraints != nil {
		if stripped, applied := ApplyKnownParamConstraints(body, cap.Capability.ParamConstraints); len(applied) > 0 {
			body, changedBody = stripped, true
			if c != nil {
				RequestLogf(c, "[%s-ParamConstraint] 模型 %s 应用已知参数约束: %s", apiType, model, applied)
			}
		}
	}
	if upstream.ChannelUID != "" {
		if state, ok := channelCompatCache.OutputLimit(upstream.ChannelUID, autopilot.KeyHashFromAPIKey(apiKey), model); ok && state.MaxOutputTokens > 0 {
			if clamped, changed := clampMaxTokensInBody(body, kind, state.MaxOutputTokens); changed {
				body, changedBody = clamped, true
				if c != nil {
					RequestLogf(c, "[%s-OutputLimit] 渠道 %s 模型 %s 按实测上限 %d 下调最大输出 token（来源 %s）", apiType, upstream.Name, model, state.MaxOutputTokens, state.Source)
				}
			}
		}
	}
	if c != nil && changedBody {
		RestoreRequestBody(c, body)
		c.Set("requestBodyBytes", body)
	}
	return body
}

func applyAttemptLearnedCompatibility(c *gin.Context, body []byte, apiType string, upstream *config.UpstreamConfig, apiKey, model string) []byte {
	if upstream.ChannelUID == "" {
		return body
	}
	keyHash := autopilot.KeyHashFromAPIKey(apiKey)
	for _, trait := range [...]config.CompatTrait{
		config.TraitDowngradeDeveloperRole,
		config.TraitStripImageGenTool,
		config.TraitPassbackThinkingBlocks,
		config.TraitPassbackReasoningContent,
		config.TraitStripEmptyTextBlocks,
		config.TraitNormalizeNonstandardChatRoles,
		config.TraitCodexNativeToolPassthrough,
		config.TraitUnsupportedBetaHeader,
	} {
		if state, ok := channelCompatCache.Trait(upstream.ChannelUID, keyHash, model, trait); ok {
			upstream.SetLearnedCompatTrait(trait, state.Enabled)
			if c != nil {
				channelCompatCache.MarkApplied(upstream.ChannelUID, keyHash, model, trait)
			}
			if trait == config.TraitUnsupportedBetaHeader && state.Enabled {
				if tokens := config.ExtractRejectedBetaTokens(state.Evidence); len(tokens) > 0 {
					upstream.SetLearnedRejectedBetaTokens(tokens)
				}
			}
		}
	}
	if params := deprecatedParamCache.Params(upstream.ChannelUID, keyHash, model); len(params) > 0 {
		if stripped, modified := StripDeprecatedParams(body, params); modified {
			body = stripped
			if c != nil {
				RestoreRequestBody(c, body)
				c.Set("requestBodyBytes", body)
				deprecatedParamCache.MarkStripped(upstream.ChannelUID, keyHash, model)
				RequestLogf(c, "[%s-DeprecatedParam] 渠道 %s 模型 %s 预剥离已知弃用参数: %s", apiType, upstream.Name, model, params)
			}
		}
	}
	return body
}

func newAttemptEndpointPolicy(c *gin.Context, model string, upstream *config.UpstreamConfig) (policy *autopilot.EndpointAttemptPolicy) {
	if endpointPolicyProviderHook == nil {
		return nil
	}
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[Autopilot-EndpointPolicy] endpointPolicyProviderHook panic: %v", r)
		}
	}()
	return endpointPolicyProviderHook(c, model, upstream)
}

func resolveAttemptEndpointTarget(policy *autopilot.EndpointAttemptPolicy, channelUID, baseURL, apiKey, endpointUID string) (target *autopilot.ResolvedRouteTarget, reason string) {
	if policy == nil {
		return nil, ""
	}
	if policy.ResolvedTargetForBinding != nil {
		target, reason = policy.ResolvedTargetForBinding(channelUID, baseURL, apiKey)
	}
	if target == nil && policy.ResolvedTargetByEndpointUID != nil {
		if t, why := policy.ResolvedTargetByEndpointUID(endpointUID); t != nil {
			return t, ""
		} else if reason == "" {
			reason = why
		}
	}
	if target == nil && policy.ResolvedModelByEndpointUID != nil {
		if model := policy.ResolvedModelByEndpointUID(endpointUID); model != "" {
			return &autopilot.ResolvedRouteTarget{Model: model}, ""
		}
	}
	return target, reason
}

func resolveAttemptEffort(target *autopilot.ResolvedRouteTarget, model, effort string) *autopilot.ResolvedRouteTarget {
	if effort == "" || (target != nil && target.Effort != "") {
		return target
	}
	pinned := autopilot.ResolvedRouteTarget{Model: model}
	if target != nil {
		pinned = *target
	}
	pinned.Effort, pinned.EffortDecided = autopilot.EffortLevel(effort), true
	return &pinned
}

func attemptTargetRejectsTools(body []byte, upstream *config.UpstreamConfig, kind scheduler.ChannelKind, keyHash, model string) bool {
	if cache := config.SharedChannelCompatCache(); cache != nil && BodyHasTools(body) {
		state, ok := cache.Trait(config.ToolRouteIdentity(upstream, string(kind)), keyHash, model, config.TraitNoToolCallSupport)
		return ok && state.Enabled
	}
	return false
}
