package scheduler

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"time"
)

const recheckDailyFailureLimit = 10

type recheckTargetState struct {
	active  bool
	retryAt time.Time
}

type recheckDailyState struct {
	Day             string `json:"day"`
	Reserved        int64  `json:"reservedMicroUSD"`
	PendingOrFailed int    `json:"pendingOrFailed"`
}

// ReserveLatencyRecheck charges the full estimated cost before any outbound send.
// A process crash leaves the reservation and its failure slot charged. The single
// active scheduler owns the ledger in its instance's writable state directory.
func (s *ChannelScheduler) ReserveLatencyRecheck(uid string, estimatedUSD float64, now time.Time) bool {
	cfg := s.configManager.GetAutopilotRouting()
	policy := cfg.EffectiveLatencyRecheck()
	if policy.MaxTrialUSD > 0 && estimatedUSD > policy.MaxTrialUSD {
		return false
	}
	limit := policy.DailyBudgetUSD
	if cfg.KillSwitch || uid == "" || !(estimatedUSD > 0 && estimatedUSD <= limit && limit <= 100000) {
		return false
	}
	cost := int64(math.Ceil(estimatedUSD * 1e6))
	maxCost := int64(math.Floor(limit * 1e6))
	s.latencyRecheckMu.Lock()
	defer s.latencyRecheckMu.Unlock()
	current := s.latencyRecheckTargets[uid]
	if current.active || now.Before(current.retryAt) {
		return false
	}
	for k, v := range s.latencyRecheckTargets {
		if v.active {
			return false
		} // One trial per scheduler, including across channels.
		if !now.Before(v.retryAt) {
			delete(s.latencyRecheckTargets, k)
		}
	}
	if !s.changeRecheckLedger(now, func(d *recheckDailyState) bool {
		if d.PendingOrFailed >= recheckDailyFailureLimit || cost > maxCost-d.Reserved {
			return false
		}
		d.Reserved += cost
		d.PendingOrFailed++
		return true
	}) {
		return false
	}
	if s.latencyRecheckTargets == nil {
		s.latencyRecheckTargets = make(map[string]recheckTargetState)
	}
	s.latencyRecheckTargets[uid] = recheckTargetState{active: true}
	return true
}

func (s *ChannelScheduler) FinishLatencyRecheck(uid string, success bool, reservedAt, now time.Time) {
	s.latencyRecheckMu.Lock()
	defer s.latencyRecheckMu.Unlock()
	if !s.latencyRecheckTargets[uid].active {
		return
	}
	if success {
		delete(s.latencyRecheckTargets, uid)
		// Don't write an older day's state over a newer ledger.
		if reservedAt.UTC().Format(time.DateOnly) == now.UTC().Format(time.DateOnly) {
			s.changeRecheckLedger(now, func(d *recheckDailyState) bool {
				if d.PendingOrFailed == 0 {
					return false
				}
				d.PendingOrFailed--
				return true
			})
		}
	} else {
		s.latencyRecheckTargets[uid] = recheckTargetState{retryAt: now.Add(5 * time.Minute)}
	}
}

func (s *ChannelScheduler) changeRecheckLedger(now time.Time, change func(*recheckDailyState) bool) bool {
	dir := s.configManager.StateDirectory()
	path := filepath.Join(dir, "latency-recheck-budget.json")
	day := now.UTC().Format(time.DateOnly)
	d := recheckDailyState{Day: day}
	data, err := os.ReadFile(path)
	if err == nil {
		if json.Unmarshal(data, &d) != nil || d.Reserved < 0 || d.PendingOrFailed < 0 {
			return false
		}
		if _, err := time.Parse(time.DateOnly, d.Day); err != nil || d.Day > day {
			return false
		}
		if d.Day < day {
			d = recheckDailyState{Day: day}
		}
	} else if !os.IsNotExist(err) {
		return false
	}
	if !change(&d) {
		return false
	}
	f, err := os.CreateTemp(dir, ".latency-recheck-*")
	if err != nil {
		return false
	}
	defer os.Remove(f.Name())
	save := json.NewEncoder(f).Encode(d)
	if save == nil {
		save = f.Sync()
	}
	if err := f.Close(); err != nil || save != nil {
		return false
	}
	return os.Rename(f.Name(), path) == nil
}
