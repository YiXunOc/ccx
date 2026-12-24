package autopilot

import (
	"sort"
	"strings"
	"time"
)

// LatencyShadowEvidence reports a counterfactual candidate-row rank, not an executed route.
type LatencyShadowEvidence struct {
	State        LatencyState `json:"state"`
	BaselineMs   int64        `json:"baselineMs,omitempty"`
	LatencyMs    int64        `json:"latencyMs,omitempty"`
	SampleWeight float64      `json:"sampleWeight,omitempty"`
	SampleAgeMs  int64        `json:"sampleAgeMs,omitempty"`
	SpeedScore   float64      `json:"speedScore"`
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
func (r *SmartRouter) attachLatencyShadow(profile *RequestProfile, entries []scoredChannelEntry, candidates []RoutingCandidate, ctx ScoringContext, now time.Time) {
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
	e.mu.RLock()
	for i, se := range entries {
		if !candidates[i].Selected {
			continue
		}
		c := se.entry
		id, cohort, ok := StreamingLatencyIdentity(profile, c.ChannelUID, c.Route.Kind, c.EndpointUID, c.KeyHash, c.ModelID, string(r.effectiveCandidateEffort(profile, c.Effort)))
		rows[i] = row{id, cohort, ok}
		if ok {
			samples[id] = e.samples[id]
		}
	}
	e.mu.RUnlock()

	type cohortEvidence struct{ byChannel map[string][]int64 }
	groups := make(map[LatencyCohort]cohortEvidence)
	estimates := make(map[LatencyIdentity]LatencyEstimate, len(samples))
	for id, points := range samples {
		// Use the same success-only latency aggregate for baseline and scoring.
		latency, weight, last := e.recentContentEstimate(points, now)
		estimates[id] = LatencyEstimate{LatencyMs: latency, EffectiveWeight: weight, LastObservedAt: last}
		if weight < 5 || latency <= 0 {
			continue
		}
		cohort := LatencyCohort{Model: id.Model, Protocol: id.Protocol, Effort: id.Effort, RequestClass: id.RequestClass}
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
		medians := make([]int64, 0, len(group.byChannel))
		for _, values := range group.byChannel {
			medians = append(medians, latencyMedian(values))
		}
		baselines[cohort] = latencyMedian(medians)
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
		out := &LatencyShadowEvidence{State: LatencyStateUnknown, BaselineMs: baseline, LatencyMs: estimate.LatencyMs, SampleWeight: estimate.EffectiveWeight, SpeedScore: 1}
		if !estimate.LastObservedAt.IsZero() {
			out.SampleAgeMs = now.Sub(estimate.LastObservedAt).Milliseconds()
		}
		if row.valid && baseline > 0 && estimate.LatencyMs > 0 {
			out.State = LatencyStateKnown
			out.SpeedScore = continuousLatencySpeedScore(e.cfg.Prior, estimate.EffectiveWeight, baseline, estimate.LatencyMs)
		}
		candidate := se.entry.ScoringCandidate
		candidate.LatencyDegraded = false // No double counting with the old slow-streak deduction.
		shadowCtx := ctx
		shadowCtx.LatencyScoreKnown, shadowCtx.LatencySpeedScore = true, out.SpeedScore
		if shadowCtx.TierMatchHint == "speed" {
			shadowCtx.TierMatchHint = ""
		}
		// Keep protocol and quality deductions already applied by the real scorer.
		baselineScore := ScoreCandidate(se.entry.ScoringCandidate, ctx)
		newScore := ScoreCandidate(candidate, shadowCtx)
		out.TotalScore = se.scored.Score + newScore.Score - baselineScore.Score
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
