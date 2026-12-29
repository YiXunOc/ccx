package vectors

import (
	"fmt"
	"strings"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/keypool"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
)

type embeddingCompatibilityKey struct {
	spaceID    string
	dimensions int
	normalized int
}

type embeddingCompatibilityCandidate struct {
	channel     scheduler.ChannelInfo
	channelName string
	actualModel string
	available   bool
	known       bool
	valid       bool
	key         embeddingCompatibilityKey
	reason      string
}

func newEmbeddingCompatibilityFilter(c *gin.Context, requestModel string, requestDimensions int) scheduler.CandidateFilterFunc {
	var anchorKey *embeddingCompatibilityKey
	mappedRequest := false
	return func(
		channels []scheduler.ChannelInfo,
		upstreamFor func(scheduler.ChannelInfo) *config.UpstreamConfig,
		candidateAvailable func(scheduler.ChannelInfo, *config.UpstreamConfig) bool,
	) ([]scheduler.ChannelInfo, error) {
		candidates := make([]embeddingCompatibilityCandidate, 0, len(channels))
		anyKnown := false

		for _, ch := range channels {
			upstream := upstreamFor(ch)
			channelName := ch.Name
			if upstream != nil && strings.TrimSpace(upstream.Name) != "" {
				channelName = upstream.Name
			}
			candidate := embeddingCompatibilityCandidate{
				channel:     ch,
				channelName: channelName,
			}
			if candidateAvailable == nil {
				candidate.available = true
			} else {
				candidate.available = candidateAvailable(ch, upstream)
			}
			if upstream == nil {
				candidate.reason = "missing upstream config"
				candidates = append(candidates, candidate)
				continue
			}

			add := func(candidate embeddingCompatibilityCandidate, target string) {
				resolved := config.ResolveEmbeddingCapability(target, upstream)
				candidate.actualModel = strings.TrimSpace(resolved.ActualModel)
				candidate.known = resolved.Known
				if candidate.known {
					candidate.key, candidate.valid, candidate.reason = embeddingCompatibilityKeyFor(resolved, requestDimensions)
					anyKnown = anyKnown || candidate.available
				}
				candidates = append(candidates, candidate)
			}
			if upstream.HasKeyModelMapping(requestModel) {
				mappedRequest = true
				for _, key := range keypool.CandidatesForModelWeighted(upstream, nil, requestModel, nil, nil, requestModel) {
					target, _ := upstream.ResolveKeyModel(requestModel, key.APIKey)
					add(candidate, target)
				}
			} else {
				target, _ := upstream.ResolveKeyModel(requestModel, "")
				add(candidate, target)
			}
		}

		if !anyKnown && anchorKey == nil {
			return channels, nil
		}

		var anchor *embeddingCompatibilityCandidate
		for i := range candidates {
			if candidates[i].available && candidates[i].known && candidates[i].valid && (anchorKey == nil || candidates[i].key == *anchorKey) {
				anchor = &candidates[i]
				break
			}
		}
		if anchor == nil {
			return nil, fmt.Errorf("no Vectors channel has embedding compatibility metadata compatible with model %q", requestModel)
		}

		if mappedRequest {
			anchorKey = &anchor.key
			c.Set(embeddingAnchorContext, *anchorKey)
		}
		filtered := make([]scheduler.ChannelInfo, 0, len(channels))
		seen := make(map[int]bool)
		for _, candidate := range candidates {
			if !candidate.available {
				common.RequestLogf(c, "[Vectors-EmbeddingCompat] skip channel [%d] %s: channel is not currently selectable for embedding compatibility",
					candidate.channel.Index, candidate.channelName)
				continue
			}
			if !candidate.known {
				common.RequestLogf(c, "[Vectors-EmbeddingCompat] skip channel [%d] %s: no embedding capability for actual_model=%q while strict compatibility is active",
					candidate.channel.Index, candidate.channelName, candidate.actualModel)
				continue
			}
			if !candidate.valid {
				common.RequestLogf(c, "[Vectors-EmbeddingCompat] skip channel [%d] %s: %s",
					candidate.channel.Index, candidate.channelName, candidate.reason)
				continue
			}
			if candidate.key != anchor.key {
				common.RequestLogf(c, "[Vectors-EmbeddingCompat] skip channel [%d] %s: incompatible embedding space actual_model=%q space=%q dimensions=%d normalized=%d anchor_channel=%s anchor_space=%q anchor_dimensions=%d anchor_normalized=%d",
					candidate.channel.Index,
					candidate.channelName,
					candidate.actualModel,
					candidate.key.spaceID,
					candidate.key.dimensions,
					candidate.key.normalized,
					anchor.channelName,
					anchor.key.spaceID,
					anchor.key.dimensions,
					anchor.key.normalized,
				)
				continue
			}
			if idx := candidate.channel.Index; !seen[idx] {
				filtered = append(filtered, candidate.channel)
				seen[idx] = true
			}
		}

		common.RequestLogf(c, "[Vectors-EmbeddingCompat] anchor channel [%d] %s: space=%q dimensions=%d normalized=%d kept=%d/%d",
			anchor.channel.Index, anchor.channelName, anchor.key.spaceID, anchor.key.dimensions, anchor.key.normalized, len(filtered), len(channels))
		return filtered, nil
	}
}

func embeddingCompatibilityKeyFor(resolved config.ResolvedEmbeddingCapability, requestDimensions int) (embeddingCompatibilityKey, bool, string) {
	actualModel := strings.TrimSpace(resolved.ActualModel)
	capability := resolved.Capability
	if capability.Dimensions < 0 {
		return embeddingCompatibilityKey{}, false, fmt.Sprintf("invalid default dimensions %d for actual_model=%q", capability.Dimensions, actualModel)
	}
	for _, dimension := range capability.SupportedDimensions {
		if dimension <= 0 {
			return embeddingCompatibilityKey{}, false, fmt.Sprintf("invalid supported dimensions %d for actual_model=%q", dimension, actualModel)
		}
	}
	if requestDimensions > 0 && !embeddingCapabilitySupportsDimensions(capability, requestDimensions) {
		return embeddingCompatibilityKey{}, false, fmt.Sprintf("requested dimensions %d are not supported by actual_model=%q", requestDimensions, actualModel)
	}

	spaceID := strings.TrimSpace(capability.EmbeddingSpaceID)
	if spaceID == "" {
		spaceID = actualModel
	}
	if spaceID == "" {
		return embeddingCompatibilityKey{}, false, "missing actual embedding model"
	}

	effectiveDimensions := capability.Dimensions
	if requestDimensions > 0 {
		effectiveDimensions = requestDimensions
	}

	return embeddingCompatibilityKey{
		spaceID:    spaceID,
		dimensions: effectiveDimensions,
		normalized: embeddingNormalizedState(capability.Normalized),
	}, true, ""
}

func embeddingCapabilitySupportsDimensions(capability config.EmbeddingCapability, requestDimensions int) bool {
	if requestDimensions <= 0 {
		return true
	}
	if capability.Dimensions == requestDimensions {
		return true
	}
	for _, dimension := range capability.SupportedDimensions {
		if dimension == requestDimensions {
			return true
		}
	}
	return false
}

func embeddingNormalizedState(normalized *bool) int {
	if normalized == nil {
		return -1
	}
	if *normalized {
		return 1
	}
	return 0
}

const embeddingAnchorContext = "ccx.embedding_compatibility_anchor"

func admitsEmbeddingAttempt(c *gin.Context, upstream *config.UpstreamConfig, model string, dimensions int) bool {
	value, _ := c.Get(embeddingAnchorContext)
	anchor, ok := value.(embeddingCompatibilityKey)
	if !ok {
		return true
	}
	resolved := config.ResolveEmbeddingCapability(model, upstream)
	if !resolved.Known {
		return false
	}
	key, valid, _ := embeddingCompatibilityKeyFor(resolved, dimensions)
	return valid && key == anchor
}
