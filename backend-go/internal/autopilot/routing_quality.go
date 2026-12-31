package autopilot

import (
	"math"
	"sort"
	"strings"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
)

// routingQualityReader owns routing reads of quality evidence. Each selection
// owns its reader; sources remain independent and are only read on demand.
// The consumer still owns scoring and determines which evidence is needed.
type routingQualityReader struct {
	profiles *ModelProfileStore
	latency  *LatencyEstimator
	channels map[string][]ModelProfile
	groups   map[qualityModelGroup][]ModelProfile
	slow     map[qualitySlowGroup]bool
}

type qualityModelGroup struct{ channel, kind, model, provider string }
type qualitySlowGroup struct {
	channel, model string
	task           TaskClass
}

type providerQualityEvidence struct {
	score, confidence float64
	source, version   string
	observedAt        time.Time
	probeLatencyMs    int64
	probeDimensions   *ProviderQualityDimensions
	known             bool
}

// profileQuality projects the stored quality evidence without guessing missing
// dimensions or applying a strategy's score transform.
func profileQuality(p *ModelProfile) providerQualityEvidence {
	q := providerQualityEvidence{score: p.ProviderQualityScore, confidence: p.ProviderQualityConfidence,
		source: p.ProviderQualitySource, version: p.ProviderQualityProbeVersion, observedAt: p.LastProbeAt}
	if strings.EqualFold(q.source, providerQualitySourceProbe) {
		q.probeDimensions = p.ProviderQualityProbeDimensions
		// L3 may retain old header timing even after a v2 reprobe.
		if q.version != providerQualityCanaryVersion {
			q.confidence = 0
		}
	} else {
		q.probeLatencyMs = p.ProbeLatencyMs
	}
	return q
}

func (q providerQualityEvidence) explicit() bool {
	return q.confidence >= .5 && !math.IsNaN(q.score) && q.score >= 0 && q.score <= 1 && (q.source == providerQualitySourceProbe || q.source == "user_feedback")
}

func (r *routingQualityReader) channelProfiles(uid string) []ModelProfile {
	if r.profiles == nil {
		return nil
	}
	if v, ok := r.channels[uid]; ok {
		return v
	}
	v := r.profiles.ListActiveByChannel(uid)
	if len(v) == 0 && r.channels == nil {
		return nil
	}
	if r.channels == nil {
		r.channels = make(map[string][]ModelProfile)
	}
	r.channels[uid] = v
	return v
}

// modelProfiles keeps the existing channel-level scope of ordinary scoring.
// A group is immutable after construction and shared by all its Key/effort rows.
func (r *routingQualityReader) modelProfiles(uid, kind, model, provider string) []ModelProfile {
	if r.profiles == nil || uid == "" || model == "" {
		return nil
	}
	profiles := r.channelProfiles(uid)
	if len(profiles) == 0 {
		return nil
	}
	key := qualityModelGroup{uid, kind, model, provider}
	if v, ok := r.groups[key]; ok {
		return v
	}
	var out []ModelProfile
	for _, p := range profiles {
		if p.ChannelKind != kind || !strings.EqualFold(p.ModelID, model) {
			continue
		}
		if p.ModelFamily == ModelFamilyUnknown || p.ModelFamily == "" {
			p.ModelFamily = InferModelFamily(p.ModelID, provider)
		}
		out = append(out, p)
	}
	if len(out) == 0 && r.groups == nil {
		return nil
	}
	if len(out) > 1 {
		sort.SliceStable(out, func(i, j int) bool {
			if out[i].MetricsKey != out[j].MetricsKey {
				return out[i].MetricsKey < out[j].MetricsKey
			}
			return out[i].UpdatedAt.Before(out[j].UpdatedAt)
		})
	}
	if r.groups == nil {
		r.groups = make(map[qualityModelGroup][]ModelProfile)
	}
	r.groups[key] = out
	return out
}

// Only global Key ranking historically checks the seven-day window.
// An empty kind preserves configured-order candidate lookup by metrics binding.
func (r *routingQualityReader) exactProfile(uid, kind, metricsKey, model string, now time.Time, requireRecent bool) providerQualityEvidence {
	return findRoutingProfileQuality(r.channelProfiles(uid), kind, metricsKey, model, now, requireRecent)
}

func findRoutingProfileQuality(profiles []ModelProfile, kind, metricsKey, model string, now time.Time, requireRecent bool) providerQualityEvidence {
	for i := range profiles {
		p := &profiles[i]
		if p.MetricsKey != metricsKey || metricsKey == "" || (kind != "" && p.ChannelKind != kind) || !strings.EqualFold(p.ModelID, model) {
			continue
		}
		if q := explicitRoutingProfileQuality(p, now, requireRecent); q.known {
			return q
		}
	}
	return providerQualityEvidence{}
}

func explicitRoutingProfileQuality(p *ModelProfile, now time.Time, requireRecent bool) providerQualityEvidence {
	q := profileQuality(p)
	if q.explicit() && (!requireRecent || (!q.observedAt.IsZero() && now.Sub(q.observedAt) <= 7*24*time.Hour)) {
		q.known = true
		return q
	}
	return providerQualityEvidence{}
}

// Read one binding at the attempt boundary, without copying unrelated model
// profiles. Keep the active inventory and case-insensitive matching rules.
func (r *routingQualityReader) bindingProfile(uid, kind, metricsKey, model string) providerQualityEvidence {
	s := r.profiles
	if s == nil || metricsKey == "" {
		return providerQualityEvidence{}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.isActiveBindingLocked(uid, kind, metricsKey) {
		return providerQualityEvidence{}
	}
	for _, p := range s.cache {
		if p.ChannelUID == uid && p.ChannelKind == kind && p.MetricsKey == metricsKey && strings.EqualFold(p.ModelID, model) {
			if q := explicitRoutingProfileQuality(p, time.Time{}, false); q.known {
				return q
			}
		}
	}
	return providerQualityEvidence{}
}

func (r *routingQualityReader) slowState(uid, model string, task TaskClass) bool {
	k := qualitySlowGroup{uid, model, task}
	if v, ok := r.slow[k]; ok {
		return v
	}
	v := r.readSlowState(uid, model, task)
	if r.slow == nil {
		r.slow = make(map[qualitySlowGroup]bool)
	}
	r.slow[k] = v
	return v
}

// snapshotLatency fills only the explicitly requested identities. Observe
// replaces, rather than mutates, each slice backing these snapshots.
func (r routingQualityReader) snapshotLatency(identities map[LatencyIdentity][]latencySample) {
	if len(identities) == 0 {
		return
	}
	r.latency.mu.RLock()
	for id := range identities {
		identities[id] = r.latency.samples[id]
	}
	r.latency.mu.RUnlock()
}

func (r routingQualityReader) estimateVisibleText(points []latencySample, now time.Time, policy config.LatencyScoringConfig) LatencyEstimate {
	window := LatencyEstimator{cfg: r.latency.cfg}
	if n := policy.MaxSampleAgeMinutes; n > 0 && time.Duration(n)*time.Minute < window.cfg.MaxAge {
		window.cfg.MaxAge = time.Duration(n) * time.Minute
	}
	ms, mass, last := window.recentEstimate(points, now, true)
	return LatencyEstimate{LatencyMs: ms, EffectiveWeight: mass, LastObservedAt: last}
}

func (r routingQualityReader) recentLatency(id LatencyIdentity, now time.Time, policy config.LatencyScoringConfig) LatencyEstimate {
	r.latency.mu.RLock()
	points := r.latency.samples[id]
	r.latency.mu.RUnlock()
	return r.estimateLatency(points, now, policy)
}

func (r routingQualityReader) estimateLatency(points []latencySample, now time.Time, policy config.LatencyScoringConfig) LatencyEstimate {
	ms, weight, last := r.latency.recentForPolicy(points, now, policy)
	return LatencyEstimate{LatencyMs: ms, EffectiveWeight: weight, LastObservedAt: last}
}
func (r *routingQualityReader) attachDomainProfiles(entry *channelScoreEntry, provider string) {
	entry.DomainProfiles = r.modelProfiles(entry.ChannelUID, entry.ChannelKind, entry.ModelID, provider)
	if len(entry.DomainProfiles) == 0 {
		entry.domainFallbackFamily = InferModelFamily(entry.ModelID, provider)
	}
}
