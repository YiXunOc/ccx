package autopilot

import (
	"strings"

	"github.com/BenedictKing/ccx/internal/config"
)

// ModelRoutingIntent 描述请求的模型身份约束；协议转换不授权模型替换。
type ModelRoutingIntent string

const (
	ModelRoutingIntentExactOnly         ModelRoutingIntent = "exact_only"
	ModelRoutingIntentClaudeAdaptive    ModelRoutingIntent = "claude_adaptive"
	ModelRoutingIntentResponsesAdaptive ModelRoutingIntent = "responses_adaptive"
)

func (i ModelRoutingIntent) AllowsSubstitution() bool { return false }

func ClassifyModelRoutingIntent(channelKind string) ModelRoutingIntent {
	return ModelRoutingIntentExactOnly
}

// routingModelTarget 只从原始模型查找当前物理渠道的单跳映射。
func routingModelTarget(original string, upstream *config.UpstreamConfig) (target string, manual bool) {
	if target = upstream.ManualModel(original); target != "" {
		return target, true
	}
	return original, false
}

func normalizeRoutingModelID(model string) string {
	return strings.ToLower(strings.TrimSpace(model))
}

func findExactModelProfile(profiles []ModelProfile, requestModel string) (ModelProfile, bool) {
	normalized := normalizeRoutingModelID(requestModel)
	for _, profile := range profiles {
		if normalizeRoutingModelID(profile.ModelID) == normalized {
			return profile, true
		}
	}
	return ModelProfile{}, false
}

// modelProfilesForRequest narrows capability evidence before quality ranking.
func modelProfilesForRequest(profiles []ModelProfile, model string) []ModelProfile {
	normalized := normalizeRoutingModelID(model)
	var matched []ModelProfile
	for _, profile := range profiles {
		if normalized != "" && normalizeRoutingModelID(profile.ModelID) == normalized {
			matched = append(matched, profile)
		}
	}
	return matched
}
