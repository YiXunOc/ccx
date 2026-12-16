package common

import (
	"net/http"
	"strings"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/messagescompat"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

// applyMessagesThinkingCompatibility is the single core boundary for the optional
// Messages thinking adapter. Rules live in messagescompat; this function only
// supplies the final physical model/capability and applies the returned body.
func applyMessagesThinkingCompatibility(
	req *http.Request,
	kind scheduler.ChannelKind,
	model string,
	upstream *config.UpstreamConfig,
	global map[string]config.UpstreamModelCapability,
	target *autopilot.ResolvedRouteTarget,
) (*messagescompat.Result, *messagescompat.Error) {
	if kind != scheduler.ChannelKindMessages || req == nil || upstream == nil {
		return nil, nil
	}
	resolved := config.ResolveUpstreamCapability(model, upstream, global)
	provider := strings.ToLower(strings.TrimSpace(resolved.Capability.Provider))
	decision := messagescompat.Decision{}
	if target != nil && target.EffortDecided {
		decision.Effort = string(target.Effort)
		decision.Decided = true
	}
	result, err := messagescompat.ApplyToRequest(req, messagescompat.Capability{
		Model:    model,
		Provider: provider,
		Endpoint: upstream.GetEffectiveBaseURL(),
		Mode:     resolved.Capability.ThinkingMode,
		Efforts:  resolved.Capability.ReasoningEfforts,
	}, decision)
	if err != nil {
		return &result, err
	}
	return &result, nil
}
