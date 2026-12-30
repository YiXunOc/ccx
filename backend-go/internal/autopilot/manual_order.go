package autopilot

import (
	"math"
	"sort"
	"strings"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/routingref"
)

// ManualOrderPreference is empty when normal routing must use the legacy strategy.
func ManualOrderPreference(cfg config.AutopilotRoutingConfig, profile *RequestProfile) CostPreferenceMode {
	if cfg.ManualOrderEnabled == nil || !*cfg.ManualOrderEnabled || cfg.KillSwitch || profile == nil || isTaskClassDisabled(cfg.DisabledTaskClasses, profile.TaskClass) {
		return ""
	}
	if v := effectiveCostPreferenceForProfile(profile); v != "" {
		return CostPreferenceMode(v)
	}
	return CostPreferenceMode(config.NormalizeCostPreferenceMode(cfg.CostPreference.GetEffectiveCostPreferenceMode(string(profile.TaskClass))))
}

// ManualOrderTrace reports configured ranks separately from legacy diagnostic scores.
type ManualOrderTrace struct {
	Preference      CostPreferenceMode `json:"preference"`
	ChannelPriority int                `json:"channelPriority"`
	KeyPosition     int                `json:"keyPosition,omitempty"`
	Quality         *float64           `json:"quality,omitempty"`
}

func manualOrderTrace(mode CostPreferenceMode, row channelScoreEntry) *ManualOrderTrace {
	if mode == "" {
		return nil
	}
	out := &ManualOrderTrace{Preference: mode, ChannelPriority: row.ChannelOrder}
	if row.KeyIdentity != "" {
		out.KeyPosition = row.KeyOrder + 1
	}
	if row.ManualOrderQuality.QualityKnown {
		q := row.ManualOrderQuality.Quality
		out.Quality = &q
	}
	return out
}

// ManualOrderItem describes relative cost and optional comparable quality, not money.
type ManualOrderItem struct {
	Cost         int
	Quality      float64
	QualityKnown bool
	Model        string
}

// ManualOrderIndices combines equally weighted ranks. Compare quality only when
// every participant has evidence for the same model; unknowns cannot be ranked.
// Use integer rank sums, so equal combined ranks retain cost order exactly.
func ManualOrderIndices(mode CostPreferenceMode, items []ManualOrderItem) []int {
	order := make([]int, len(items))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool {
		a, b := order[i], order[j]
		if mode == CostPrefQualityFirst {
			if items[a].Cost != items[b].Cost {
				return items[a].Cost > items[b].Cost
			}
			return a > b
		}
		return items[a].Cost < items[b].Cost
	})
	if mode != CostPrefBalanced || len(items) < 2 {
		return order
	}
	for _, v := range items {
		if !v.QualityKnown || v.Model == "" || !strings.EqualFold(v.Model, items[0].Model) {
			return order
		}
	}
	quality := append([]int(nil), order...)
	sort.SliceStable(quality, func(i, j int) bool { return items[quality[i]].Quality > items[quality[j]].Quality })
	ranks := make([]int, len(items))
	rank := 0
	for i, k := range quality {
		if i > 0 && items[k].Quality != items[quality[i-1]].Quality {
			rank = i
		}
		ranks[k] = rank
	}
	totals := make([]int, len(items))
	rank = 0
	for i, k := range order {
		if i > 0 && items[k].Cost != items[order[i-1]].Cost {
			rank = i
		}
		totals[k] = rank + ranks[k]
	}
	sort.SliceStable(order, func(i, j int) bool { return totals[order[i]] < totals[order[j]] })
	return order
}

// ManualOrderQuality uses explicit same-model supplier evidence, not tier priors
// or an inferred quality number copied across Keys.
func ManualOrderQuality(profiles []ModelProfile, model, metricsKey string) (float64, bool) {
	for _, p := range profiles {
		if p.MetricsKey == metricsKey && metricsKey != "" && strings.EqualFold(p.ModelID, model) && effectiveProviderQualityConfidence(p) >= 0.5 && !math.IsNaN(p.ProviderQualityScore) && p.ProviderQualityScore >= 0 && p.ProviderQualityScore <= 1 && (p.ProviderQualitySource == "probe" || p.ProviderQualitySource == "user_feedback") {
			return p.ProviderQualityScore, true
		}
	}
	return 0, false
}

func sortManualOrderRows(rows []scoredChannelEntry, pref CostPreferenceMode, intent string) {
	type group struct {
		rows []scoredChannelEntry
	}
	byRoute := map[routingref.Key]int{}
	groups := make([]group, 0)
	rejected := make([]scoredChannelEntry, 0)
	for _, row := range rows {
		if len(row.filterReasons) > 0 {
			rejected = append(rejected, row)
			continue
		}
		key := row.entry.Route.Key()
		i, ok := byRoute[key]
		if !ok {
			i = len(groups)
			byRoute[key] = i
			groups = append(groups, group{})
		}
		groups[i].rows = append(groups[i].rows, row)
	}
	if len(groups) == 0 { // Retain the existing soft-constraint fall-open semantics.
		for _, row := range rejected {
			key := row.entry.Route.Key()
			i, ok := byRoute[key]
			if !ok {
				i = len(groups)
				byRoute[key] = i
				groups = append(groups, group{})
			}
			groups[i].rows = append(groups[i].rows, row)
		}
		rejected = nil
	}
	items := make([]ManualOrderItem, len(groups))
	for i, g := range groups {
		// A Key's multiple effort rows represent one rank. Preserve its effort order.
		keyRows := map[string][]scoredChannelEntry{}
		keyNames := make([]string, 0)
		keyItems := make([]ManualOrderItem, 0)
		for _, row := range g.rows {
			e := row.entry
			if _, ok := keyRows[e.KeyIdentity]; !ok {
				item := e.ManualOrderQuality
				item.Cost, item.Model = e.KeyOrder, e.ModelID
				keyNames = append(keyNames, e.KeyIdentity)
				keyItems = append(keyItems, item)
			}
			keyRows[e.KeyIdentity] = append(keyRows[e.KeyIdentity], row)
		}
		ordered := ManualOrderIndices(pref, keyItems)
		groups[i].rows = nil
		for _, k := range ordered {
			groups[i].rows = append(groups[i].rows, keyRows[keyNames[k]]...)
		}
		chosen := keyItems[ordered[0]]
		chosen.Cost = g.rows[0].entry.ChannelOrder
		items[i] = chosen
	}
	order := ManualOrderIndices(pref, items)
	if intent != "" {
		for i, k := range order {
			if groups[k].rows[0].entry.ChannelUID == intent {
				copy(order[1:i+1], order[:i])
				order[0] = k
				break
			}
		}
	}
	out := rows[:0]
	for _, i := range order {
		out = append(out, groups[i].rows...)
	}
	out = append(out, rejected...)
}
