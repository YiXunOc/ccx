package autopilot

import (
	"math"
	"strings"
	"sync"
	"time"
)

const (
	latencyEvidenceHalfLife = 5 * time.Minute
	latencyEvidenceMaxAge   = 30 * time.Minute
	latencyNeutralPrior     = 4.0
	latencyMaxIdentities    = 10000
)

type LatencyOutcome string

const (
	LatencyOutcomeSuccess          LatencyOutcome = "success"
	LatencyOutcomeQualifiedTimeout LatencyOutcome = "qualified_pre_content_timeout"
	LatencyOutcomeCancelled        LatencyOutcome = "cancelled"
	LatencyOutcomeSuperseded       LatencyOutcome = "superseded"
	LatencyOutcomeNotSent          LatencyOutcome = "not_sent"
)

type LatencyState string

const (
	LatencyStateUnknown LatencyState = "unknown"
	LatencyStateKnown   LatencyState = "known"
)

type LatencyIdentity struct {
	ChannelUID   string
	Protocol     string
	EndpointUID  string
	KeyHash      string
	Model        string
	Effort       string
	RequestClass string
}

type LatencyCohort struct {
	Model        string
	Protocol     string
	Effort       string
	RequestClass string
	// BaselineMs must be the same frozen value for every candidate in one decision.
	BaselineMs int64
}

type LatencyObservation struct {
	FirstContentMs     int64
	FirstVisibleTextMs int64
	WaitBudgetMs       int64
	At                 time.Time
	Outcome            LatencyOutcome
}

type LatencyEstimatorConfig struct {
	HalfLife time.Duration
	MaxAge   time.Duration
	Prior    float64
}

type LatencyEstimate struct {
	State           LatencyState
	Score           float64
	BaselineMs      int64
	LatencyMs       int64
	EffectiveWeight float64
	TimeoutWeight   float64
	LastObservedAt  time.Time
}

type latencySample struct {
	latencyMs     int64
	visibleTextMs int64
	waitBudgetMs  int64
	at            time.Time
	outcome       LatencyOutcome
}

// LatencyEstimator is bounded to a recent in-memory observation window. It never stores prompts or credentials.
type LatencyEstimator struct {
	mu        sync.RWMutex
	cfg       LatencyEstimatorConfig
	samples   map[LatencyIdentity][]latencySample
	lastSweep time.Time
}

func NewLatencyEstimator(cfg LatencyEstimatorConfig) *LatencyEstimator {
	if cfg.HalfLife <= 0 {
		cfg.HalfLife = latencyEvidenceHalfLife
	}
	if cfg.MaxAge <= 0 {
		cfg.MaxAge = latencyEvidenceMaxAge
	}
	if cfg.Prior <= 0 {
		cfg.Prior = latencyNeutralPrior
	}
	return &LatencyEstimator{cfg: cfg, samples: make(map[LatencyIdentity][]latencySample)}
}

// Observe adds only evidence that can describe an upstream attempt. Cancellations, racing losers and unsent attempts are ignored.
func (e *LatencyEstimator) Observe(identity LatencyIdentity, cohort LatencyCohort, observation LatencyObservation) bool {
	if e == nil || !validLatencyIdentity(identity) || !latencyIdentityMatchesCohort(identity, cohort) {
		return false
	}
	if observation.At.IsZero() {
		observation.At = time.Now()
	}
	switch observation.Outcome {
	case LatencyOutcomeSuccess:
		if observation.FirstContentMs <= 0 && observation.FirstVisibleTextMs <= 0 {
			return false
		}
	case LatencyOutcomeQualifiedTimeout:
		if observation.WaitBudgetMs <= 0 {
			return false
		}
	default:
		return false
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.lastSweep.IsZero() || observation.At.Sub(e.lastSweep) >= e.cfg.MaxAge {
		for id, points := range e.samples {
			if age := observation.At.Sub(points[len(points)-1].at); age > e.cfg.MaxAge && age >= 0 {
				delete(e.samples, id)
			}
		}
		e.lastSweep = observation.At
	}
	if _, exists := e.samples[identity]; !exists && len(e.samples) >= latencyMaxIdentities {
		var oldest LatencyIdentity
		var oldestAt time.Time
		for id, points := range e.samples {
			at := points[len(points)-1].at
			if oldestAt.IsZero() || at.Before(oldestAt) {
				oldest, oldestAt = id, at
			}
		}
		delete(e.samples, oldest)
	}
	old := e.samples[identity]
	kept := make([]latencySample, 0, len(old)+1)
	for _, sample := range old {
		if age := observation.At.Sub(sample.at); age >= 0 && age <= e.cfg.MaxAge {
			kept = append(kept, sample)
		}
	}
	kept = append(kept, latencySample{
		latencyMs: observation.FirstContentMs, visibleTextMs: observation.FirstVisibleTextMs, waitBudgetMs: observation.WaitBudgetMs,
		at: observation.At, outcome: observation.Outcome,
	})
	if len(kept) > 256 {
		kept = append([]latencySample(nil), kept[len(kept)-256:]...)
	}
	e.samples[identity] = kept
	return true
}

func (e *LatencyEstimator) CohortBaseline(cohort LatencyCohort, now time.Time) (int64, bool) {
	if e == nil || !validLatencyCohort(cohort) {
		return 0, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	e.mu.RLock()
	byChannel := make(map[string][]int64)
	for id, points := range e.samples {
		if !latencyIdentityMatchesCohort(id, cohort) {
			continue
		}
		value, weight, _ := e.recentContentEstimate(points, now)
		if value > 0 && weight >= 5 {
			byChannel[id.ChannelUID] = append(byChannel[id.ChannelUID], value)
		}
	}
	e.mu.RUnlock()
	if len(byChannel) < 2 {
		return 0, false
	}
	return balancedLatencyMedian(byChannel), true
}

func balancedLatencyMedian(byChannel map[string][]int64) int64 {
	medians := make([]int64, 0, len(byChannel))
	for _, values := range byChannel {
		medians = append(medians, latencyMedian(values))
	}
	return latencyMedian(medians)
}

func validLatencyCohort(cohort LatencyCohort) bool {
	return strings.TrimSpace(cohort.Model) != "" && strings.TrimSpace(cohort.Protocol) != "" &&
		strings.TrimSpace(cohort.Effort) != "" && strings.TrimSpace(cohort.RequestClass) != ""
}
func (e *LatencyEstimator) Score(identity LatencyIdentity, cohort LatencyCohort, now time.Time) LatencyEstimate {
	neutral := LatencyEstimate{State: LatencyStateUnknown, Score: 1, BaselineMs: cohort.BaselineMs}
	if e == nil || !validLatencyIdentity(identity) || !latencyIdentityMatchesCohort(identity, cohort) || cohort.BaselineMs <= 0 {
		return neutral
	}
	if now.IsZero() {
		now = time.Now()
	}

	e.mu.RLock()
	samples := append([]latencySample(nil), e.samples[identity]...)
	e.mu.RUnlock()

	var mass, logLatency, timeoutMass float64
	var last time.Time
	for _, sample := range samples {
		age := now.Sub(sample.at)
		if age < 0 || age > e.cfg.MaxAge || sample.outcome == LatencyOutcomeSuccess && sample.latencyMs <= 0 {
			continue
		}
		weight := math.Exp2(-age.Seconds() / e.cfg.HalfLife.Seconds())
		if sample.at.After(last) {
			last = sample.at
		}
		switch sample.outcome {
		case LatencyOutcomeSuccess:
			if sample.latencyMs > 0 {
				mass += weight
				logLatency += weight * math.Log(float64(sample.latencyMs))
			}
		case LatencyOutcomeQualifiedTimeout:
			timeoutMass += weight
		}
	}
	if mass+timeoutMass <= 0 {
		return neutral
	}

	latencyMs := int64(0)
	quality := 1.0
	if mass > 0 {
		latencyMs = int64(math.Exp(logLatency / mass))
		if latencyMs <= 0 {
			return neutral
		}
		quality = 2 * float64(cohort.BaselineMs) / (float64(cohort.BaselineMs) + float64(latencyMs))
	}
	denom := e.cfg.Prior + mass + timeoutMass
	score := (e.cfg.Prior + mass*quality) / denom
	if score < 0 {
		score = 0
	}
	if score > 2 {
		score = 2
	}
	return LatencyEstimate{
		State: LatencyStateKnown, Score: score, BaselineMs: cohort.BaselineMs,
		LatencyMs: latencyMs, EffectiveWeight: mass, TimeoutWeight: timeoutMass, LastObservedAt: last,
	}
}

// recentContentEstimate excludes timeout observations from speed; their effect
// belongs to the separate reliability path.
func (e *LatencyEstimator) recentContentEstimate(samples []latencySample, now time.Time) (int64, float64, time.Time) {
	return e.recentEstimate(samples, now, false)
}

func (e *LatencyEstimator) recentEstimate(samples []latencySample, now time.Time, visibleText bool) (int64, float64, time.Time) {
	var mass, logs float64
	var last time.Time
	for _, s := range samples {
		age := now.Sub(s.at)
		ms := s.latencyMs
		if visibleText {
			ms = s.visibleTextMs
		}
		if age < 0 || age > e.cfg.MaxAge || s.outcome != LatencyOutcomeSuccess || ms <= 0 {
			continue
		}
		weight := math.Exp2(-age.Seconds() / e.cfg.HalfLife.Seconds())
		mass += weight
		logs += weight * math.Log(float64(ms))
		if s.at.After(last) {
			last = s.at
		}
	}
	if mass == 0 {
		return 0, 0, time.Time{}
	}
	return int64(math.Round(math.Exp(logs / mass))), mass, last
}

func continuousLatencySpeedScore(prior, mass float64, baseline, latency int64) float64 {
	q := 2 * float64(baseline) / (float64(baseline) + float64(latency))
	return (prior + mass*q) / (prior + mass)
}

func validLatencyIdentity(id LatencyIdentity) bool {
	return strings.TrimSpace(id.ChannelUID) != "" && strings.TrimSpace(id.Protocol) != "" &&
		strings.TrimSpace(id.EndpointUID) != "" && strings.TrimSpace(id.KeyHash) != "" &&
		strings.TrimSpace(id.Model) != "" && strings.TrimSpace(id.Effort) != "" &&
		strings.TrimSpace(id.RequestClass) != ""
}

func latencyIdentityMatchesCohort(id LatencyIdentity, cohort LatencyCohort) bool {
	return id.Model == cohort.Model && id.Protocol == cohort.Protocol &&
		id.Effort == cohort.Effort && id.RequestClass == cohort.RequestClass
}
