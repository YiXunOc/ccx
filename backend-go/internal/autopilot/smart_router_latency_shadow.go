package autopilot

import (
	"github.com/BenedictKing/ccx/internal/config"
	"hash/fnv"
	"sort"
	"strings"
	"time"
)

// LatencyShadowEvidence reports a counterfactual candidate-row rank, not an executed route.
type LatencyShadowEvidence struct {
	Applied      bool         `json:"applied,omitempty"`
	State        LatencyState `json:"state"`
	BaselineMs   int64        `json:"baselineMs,omitempty"`
	LatencyMs    int64        `json:"latencyMs,omitempty"`
	SampleWeight float64      `json:"sampleWeight,omitempty"`
	SampleAgeMs  int64        `json:"sampleAgeMs,omitempty"`
	SpeedScore   float64      `json:"speedScore"`
	SpeedSource  string       `json:"speedSource"`
	TotalScore   float64      `json:"totalScore"`
	Rank         int          `json:"rank"`
}

// StreamingLatencyIdentity is shared by the observation producer and the shadow reader.
func StreamingLatencyIdentity(profile *RequestProfile, channel, protocol, endpoint, keyHash, model, effort string) (LatencyIdentity, LatencyCohort, bool) {
	if profile == nil || !profile.Streaming || profile.Operation != "completion" || profile.EstTokens <= 0 || profile.TaskClass == "" {
		return LatencyIdentity{}, LatencyCohort{}, false
	}
	shape := "text"
	if profile.HasImage || profile.HasDocument || profile.ToolUseNeed {
		// Combine shape bits so tool/vision/document requests do not borrow text evidence.
		shape = ""
		if profile.HasImage {
			shape += "image+"
		}
		if profile.HasDocument {
			shape += "document+"
		}
		if profile.ToolUseNeed {
			shape += "tools+"
		}
		shape = strings.TrimSuffix(shape, "+")
	}
	effort = strings.TrimSpace(effort)
	if effort == "" {
		effort = "unknown"
	} else if normalized := NormalizeEffortLevel(effort); normalized != "" {
		effort = string(normalized)
	} else {
		return LatencyIdentity{}, LatencyCohort{}, false
	}
	cohort := LatencyCohort{Model: strings.TrimSpace(model), Protocol: protocol, Effort: effort, RequestClass: string(profile.TaskClass) + "/" + classifyTokenBucket(profile.EstTokens) + "/" + shape}
	id := LatencyIdentity{ChannelUID: channel, Protocol: protocol, EndpointUID: endpoint, KeyHash: keyHash, Model: cohort.Model, Effort: effort, RequestClass: cohort.RequestClass}
	return id, cohort, validLatencyIdentity(id)
}

// Read only the eligible candidate identities, taking one immutable sample snapshot
// per decision. Observe replaces slices, so their backing arrays stay immutable.
func (r *SmartRouter) attachLatencyShadow(profile *RequestProfile, entries []scoredChannelEntry, candidates []RoutingCandidate, ctx ScoringContext, now time.Time, policy config.LatencyScoringConfig, effort decisionEffortPolicy) {
	if r.latencyEstimator == nil || !profile.Streaming || len(entries) < 2 {
		return
	}
	type row struct {
		id     LatencyIdentity
		cohort LatencyCohort
		valid  bool
	}
	rows := make([]row, len(entries))
	e := r.latencyEstimator
	samples := make(map[LatencyIdentity][]latencySample)
	for i, se := range entries {
		if !candidates[i].Selected {
			continue
		}
		c := se.entry
		id, cohort, ok := StreamingLatencyIdentity(profile, c.ChannelUID, c.Route.Kind, c.EndpointUID, c.KeyHash, c.ModelID, string(effort.effectiveCandidateEffort(profile, c.Effort)))
		rows[i] = row{id, comparisonGroup(cohort), ok}
		if ok {
			samples[id] = nil
		}
	}
	e.mu.RLock()
	for id := range samples {
		samples[id] = e.samples[id]
	}
	e.mu.RUnlock()

	type cohortEvidence struct{ byChannel map[string][]int64 }
	groups := make(map[LatencyCohort]cohortEvidence)
	estimates := make(map[LatencyIdentity]LatencyEstimate, len(samples))
	for id, points := range samples {
		// Use the same success-only latency aggregate for baseline and scoring.
		latency, weight, last := e.recentForPolicy(points, now, policy)
		estimates[id] = LatencyEstimate{LatencyMs: latency, EffectiveWeight: weight, LastObservedAt: last}
		if weight < policy.MinimumWeight() || latency <= 0 {
			continue
		}
		cohort := LatencyCohort{Model: id.Model, Protocol: id.Protocol, Effort: id.Effort, RequestClass: id.RequestClass}
		cohort = comparisonGroup(cohort)
		group := groups[cohort]
		if group.byChannel == nil {
			group.byChannel = make(map[string][]int64)
			groups[cohort] = group
		}
		group.byChannel[id.ChannelUID] = append(group.byChannel[id.ChannelUID], latency)
	}
	baselines := make(map[LatencyCohort]int64, len(groups))
	for cohort, group := range groups {
		if len(group.byChannel) < 2 {
			continue
		}
		baselines[cohort] = balancedLatencyMedian(group.byChannel)
	}

	shadow := make([]scoredChannelEntry, 0, len(entries))
	evidence := make([]*LatencyShadowEvidence, 0, len(entries))
	for i, se := range entries {
		if !candidates[i].Selected {
			continue
		}
		row := rows[i]
		baseline := baselines[row.cohort]
		estimate := estimates[row.id]
		out := &LatencyShadowEvidence{State: LatencyStateUnknown, BaselineMs: baseline, LatencyMs: estimate.LatencyMs, SampleWeight: estimate.EffectiveWeight, SpeedScore: 1, SpeedSource: "legacy"}
		if !estimate.LastObservedAt.IsZero() {
			out.SampleAgeMs = now.Sub(estimate.LastObservedAt).Milliseconds()
		}
		if row.valid && estimate.EffectiveWeight >= policy.MinimumWeight() && baseline > 0 && estimate.LatencyMs > 0 {
			out.State = LatencyStateKnown
			out.SpeedSource = "measured"
			out.SpeedScore = continuousLatencySpeedScore(e.cfg.Prior, estimate.EffectiveWeight, baseline, estimate.LatencyMs)
		}
		out.TotalScore = se.scored.Score
		if row.valid && baseline > 0 {
			if out.State == LatencyStateUnknown {
				out.SpeedSource = "neutral"
			}
			out.TotalScore = latencyReplacement(se, ctx, out.SpeedScore).Score
		}
		se.scored.Score = out.TotalScore
		se.latencyShadowIndex = len(evidence)
		evidence = append(evidence, out)
		shadow = append(shadow, se)
		candidates[i].LatencyShadow = out
	}
	sortScoredChannelEntries(shadow, profile.Model)
	for rank, entry := range shadow {
		evidence[entry.latencyShadowIndex].Rank = rank + 1
	}
}

func latencyMedian(values []int64) int64 {
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	m := len(values) / 2
	if len(values)%2 != 0 {
		return values[m]
	}
	return values[m-1] + (values[m]-values[m-1])/2
}

// Only simple text completions may compare across compatible serializers.
// Observation identity (including physical protocol) is never rewritten.
func comparisonGroup(c LatencyCohort) LatencyCohort {
	if strings.HasSuffix(c.RequestClass, "/text") {
		c.Protocol = ""
	}
	return c
}

func latencyReplacement(se scoredChannelEntry, ctx ScoringContext, speed float64) ScoredCandidate {
	c := se.entry.ScoringCandidate
	before := ScoreCandidate(c, ctx)
	ctx.LatencyScoreKnown = true
	ctx.LatencySpeedScore = speed
	if ctx.TierMatchHint == "speed" {
		ctx.TierMatchHint = ""
	}
	after := ScoreCandidate(c, ctx)
	// Preserve non-latency adjustments applied outside ScoreCandidate.
	s := se.scored
	s.Score += after.Score - before.Score
	s.Penalty += after.Penalty - before.Penalty
	s.SpeedScore = after.SpeedScore
	s.TierMatchBonus = after.TierMatchBonus
	return s
}

func serveLatency(policy config.LatencyScoringConfig, p *RequestProfile) bool {
	if policy.Mode == "active" {
		return true
	}
	if policy.Mode != "canary" || policy.CanaryPercent <= 0 || policy.CanaryPercent > 100 {
		return false
	}
	key := p.SessionID
	if key == "" {
		key = p.PromptHash
	}
	if key == "" {
		return false
	}
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(key))
	return int(hash.Sum32()%100) < policy.CanaryPercent
}

// rankByLatency consumes the same frozen snapshot as shadow. Only admitted
// candidates in ready groups get replacement scores, before physical route dedup.
func (r *SmartRouter) rankByLatency(p *RequestProfile, rows []scoredChannelEntry, ctx ScoringContext, at time.Time, policy config.LatencyScoringConfig, effort decisionEffortPolicy) bool {
	if len(rows) < 2 {
		return false
	}
	candidates := make([]RoutingCandidate, len(rows))
	for i := range rows {
		candidates[i].Selected = len(rows[i].filterReasons) == 0
	}
	r.attachLatencyShadow(p, rows, candidates, ctx, at, policy, effort)
	enabled := serveLatency(policy, p)
	applied := false
	for i, c := range candidates {
		row := &rows[i]
		h := c.LatencyShadow
		row.latencyEvidence = h
		if !enabled || h == nil || h.BaselineMs <= 0 {
			continue
		}
		before := row.scored.Score
		row.scored = latencyReplacement(*row, ctx, h.SpeedScore)
		row.entry.ConversionPenalty = 0
		row.entry.EffortAwareTotalScore += row.scored.Score - before
		h.Applied = h.State == LatencyStateKnown
		applied = true
	}
	return applied
}
func (e *LatencyEstimator) recentForPolicy(points []latencySample, now time.Time, policy config.LatencyScoringConfig) (int64, float64, time.Time) {
	window := LatencyEstimator{cfg: e.cfg}
	if n := policy.MaxSampleAgeMinutes; n > 0 && n < 30 {
		window.cfg.MaxAge = time.Duration(n) * time.Minute
	}
	return window.recentContentEstimate(points, now)
}
