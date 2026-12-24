package autopilot

import (
	"context"
	"sort"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

// OverflowRedirectCandidates 枚举可用于重试的物理路由，模型只允许原值或该渠道的手动目标。
// 调度器负责下游可执行性和已失败路由校验；这里保留同协议优先以及质量排序。
func (m *Manager) OverflowRedirectCandidates(ctx context.Context, requestKind scheduler.ChannelKind, requestModel string, inputTokens int) []scheduler.ChannelInfo {
	if m == nil || m.modelProfileStore == nil || inputTokens <= 0 || requestModel == "" {
		return nil
	}
	cfg := m.cfgManager.GetConfig()

	// 显式有序协议切片替换 map 遍历：请求协议优先，其后按固定协议顺序，
	// 保证对同一配置重复运行的结果顺序一致（map 遍历顺序随机，会让同名候选
	// 的取舍受哈希布局影响）。
	protocolOrder := []scheduler.ChannelKind{
		scheduler.ChannelKindResponses,
		scheduler.ChannelKindChat,
		scheduler.ChannelKindMessages,
		scheduler.ChannelKindGemini,
	}
	orderedKinds := make([]scheduler.ChannelKind, 0, len(protocolOrder))
	for _, k := range protocolOrder {
		if k == requestKind {
			orderedKinds = append(orderedKinds, k)
		}
	}
	for _, k := range protocolOrder {
		if k != requestKind {
			orderedKinds = append(orderedKinds, k)
		}
	}

	type protocolPool struct {
		kind     scheduler.ChannelKind
		upstream config.UpstreamConfig
		index    int
	}
	var pools []protocolPool
	for _, kind := range orderedKinds {
		var upstreams []config.UpstreamConfig
		switch kind {
		case scheduler.ChannelKindResponses:
			upstreams = cfg.ResponsesUpstream
		case scheduler.ChannelKindChat:
			upstreams = cfg.ChatUpstream
		case scheduler.ChannelKindMessages:
			upstreams = cfg.Upstream
		case scheduler.ChannelKindGemini:
			upstreams = cfg.GeminiUpstream
		}
		for i := range upstreams {
			if upstreams[i].ChannelUID != "" {
				pools = append(pools, protocolPool{kind: kind, upstream: upstreams[i], index: i})
			}
		}
	}
	if len(pools) == 0 {
		return nil
	}

	type redirectCandidate struct {
		info   scheduler.ChannelInfo
		tier   QualityTier
		native bool
	}
	best := make([]redirectCandidate, 0)
	seen := make(map[scheduler.ChannelRouteKey]bool)
	for _, pool := range pools {
		if !pool.upstream.SupportsModel(requestModel) {
			continue
		}
		target, _ := routingModelTarget(requestModel, &pool.upstream)
		for _, p := range m.modelProfileStore.ListActiveByChannel(pool.upstream.ChannelUID) {
			if !p.ProbeSuccess {
				continue
			}
			if normalizeRoutingModelID(p.ModelID) != normalizeRoutingModelID(target) || p.ChannelKind != string(pool.kind) {
				continue
			}
			route := scheduler.ChannelRouteRef{Kind: string(pool.kind), Index: pool.index, ChannelUID: pool.upstream.ChannelUID}
			if seen[route.Key()] {
				continue
			}
			seen[route.Key()] = true
			best = append(best, redirectCandidate{
				info: scheduler.ChannelInfo{
					Route:            route,
					Index:            pool.index,
					Name:             pool.upstream.Name,
					Priority:         pool.index,
					Status:           pool.upstream.Status,
					ActualModel:      target,
					OverflowRedirect: true,
				},
				tier:   p.QualityTier,
				native: pool.kind == requestKind,
			})
		}
	}
	if len(best) == 0 {
		return nil
	}

	// 同协议优先，其后质量档降序、稳定兜底键（名称、路由身份、模型）
	sort.SliceStable(best, func(i, j int) bool {
		if best[i].native != best[j].native {
			return best[i].native
		}
		if qualityTierRank(best[i].tier) != qualityTierRank(best[j].tier) {
			return qualityTierRank(best[i].tier) > qualityTierRank(best[j].tier)
		}
		if best[i].info.Name != best[j].info.Name {
			return best[i].info.Name < best[j].info.Name
		}
		if best[i].info.Route.Kind != best[j].info.Route.Kind {
			return best[i].info.Route.Kind < best[j].info.Route.Kind
		}
		if best[i].info.Route.Index != best[j].info.Route.Index {
			return best[i].info.Route.Index < best[j].info.Route.Index
		}
		if best[i].info.Route.ChannelUID != best[j].info.Route.ChannelUID {
			return best[i].info.Route.ChannelUID < best[j].info.Route.ChannelUID
		}
		return best[i].info.ActualModel < best[j].info.ActualModel
	})
	candidates := make([]scheduler.ChannelInfo, 0, len(best))
	for rank, c := range best {
		c.info.Priority = rank // 注入候选按选型名次排优先级
		candidates = append(candidates, c.info)
	}
	return candidates
}
