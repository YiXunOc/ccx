package metrics

import (
	"fmt"
	"time"
)

// AttemptLease identifies an actual outbound attempt and the breaker generation it entered.
// A zero lease is inert (for legacy callers and channels without an identity).
type AttemptLease struct {
	key        modelCircuitKey
	generation uint64
	requestID  string
	recovery   bool
	valid      bool
	terminal   *bool // shared by copies; protected by tracker.mu
}

const transientIsolation = 10 * time.Second
const recoverySuccessTarget = 2
const transientFailureWindow = 5 * time.Minute
const transientFailureThreshold = 3

type transientFailureEvidence struct {
	requestID string
	at        time.Time
}

type transientCircuitState struct {
	generation uint64
	until      time.Time
	pending    bool
	inFlight   int
	active     int // all admitted attempts in this generation, including normal traffic
	successes  int
	failures   []transientFailureEvidence
}

// AcquireAttempt is called only when the selected key is about to go outbound;
// candidate enumeration must never consume recovery capacity.
func (t *ModelCircuitTracker) AcquireAttempt(channelUID, keyHash, model string, requestID ...string) (AttemptLease, bool) {
	return t.acquireAttemptAt(channelUID, keyHash, model, time.Now(), requestID...)
}
func (t *ModelCircuitTracker) acquireAttemptAt(channelUID, keyHash, model string, now time.Time, requestID ...string) (AttemptLease, bool) {
	if t == nil || channelUID == "" {
		return AttemptLease{}, true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, name := range []string{"", model} {
		if name == model && name == "" {
			continue
		}
		st := t.transient[modelCircuitKey{channelUID, keyHash, name}]
		if st != nil && st.pending && (now.Before(st.until) || st.inFlight >= 1) {
			return AttemptLease{}, false
		}
	}
	key := modelCircuitKey{channelUID, keyHash, model}
	st := t.transient[key]
	if st == nil {
		t.transientGeneration++
		st = &transientCircuitState{generation: t.transientGeneration}
		t.transient[key] = st
	}
	id := ""
	if len(requestID) > 0 {
		id = requestID[0]
	}
	if id == "" {
		// Existing callers without a correlation ID retain one-attempt-one-evidence semantics.
		t.transientGeneration++
		id = fmt.Sprintf("attempt:%d", t.transientGeneration)
	}
	lease := AttemptLease{key: key, generation: st.generation, requestID: id, recovery: st.pending, valid: true, terminal: new(bool)}
	st.active++
	if st.pending {
		st.inFlight++
	}
	return lease, true
}

// ValidateAttempt rechecks the exact admitted generation after other admission
// work (notably key leasing) may have run. It does not consume another slot.
func (t *ModelCircuitTracker) ValidateAttempt(lease AttemptLease) bool {
	if t == nil || !lease.valid {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.transient[lease.key]
	if st == nil || st.generation != lease.generation || lease.terminal == nil || *lease.terminal {
		return false
	}
	// A recovery lease remains valid while it owns the pending probe; an older
	// ordinary lease must not pass after another attempt opened isolation.
	if st.pending && !lease.recovery {
		return false
	}
	now := time.Now()
	for _, model := range []string{"", lease.key.model} {
		key := modelCircuitKey{lease.key.channelUID, lease.key.keyHash, model}
		if legacy := t.states[key]; legacy != nil && !legacy.openUntil.IsZero() && now.Before(legacy.openUntil) {
			return false
		}
		// A separately opened global transient gate also blocks this lease.
		if model == "" && lease.key.model != "" {
			if global := t.transient[key]; global != nil && global.pending && (now.Before(global.until) || global.inFlight >= 1) {
				return false
			}
		}
		if model == lease.key.model {
			break
		}
	}
	return true
}

// ReleaseAttempt frees an uncompleted recovery slot (cancel, racing loss, retry,
// or an error that is deliberately excluded from breaker accounting).
func (t *ModelCircuitTracker) ReleaseAttempt(lease AttemptLease) { t.releaseAttempt(lease) }
func (t *ModelCircuitTracker) releaseAttempt(lease AttemptLease) {
	if t == nil || !lease.valid {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if lease.terminal == nil || *lease.terminal {
		return
	}
	*lease.terminal = true
	st := t.transient[lease.key]
	if st == nil || st.generation != lease.generation {
		return
	}
	if st.active > 0 {
		st.active--
	}
	if lease.recovery && st.inFlight > 0 {
		st.inFlight--
	}
	if !st.pending && st.active == 0 && len(st.failures) == 0 {
		delete(t.transient, lease.key)
	}
}

// RecordTransientFailure only isolates retryable upstream/network faults. A
// completion from an older generation cannot extend the new isolation timer.
func (t *ModelCircuitTracker) RecordTransientFailure(lease AttemptLease, summary string) (bool, time.Time) {
	return t.recordTransientFailureAt(lease, summary, time.Now())
}
func (t *ModelCircuitTracker) recordTransientFailureAt(lease AttemptLease, _ string, now time.Time) (bool, time.Time) {
	if t == nil || !lease.valid {
		return false, time.Time{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if lease.terminal == nil || *lease.terminal {
		return false, time.Time{}
	}
	*lease.terminal = true
	st := t.transient[lease.key]
	if st == nil {
		return false, time.Time{}
	}
	if st.generation != lease.generation {
		return false, st.until
	}
	if st.pending && now.Before(st.until) {
		return false, st.until
	}
	// During recovery only an admitted outbound attempt can reopen the circuit.
	if st.pending && !lease.recovery {
		return false, st.until
	}
	if !st.pending {
		if st.active > 0 {
			st.active--
		}
		fresh := st.failures[:0]
		for _, evidence := range st.failures {
			if !now.Before(evidence.at) && now.Sub(evidence.at) <= transientFailureWindow {
				fresh = append(fresh, evidence)
			}
		}
		st.failures = fresh
		for _, evidence := range st.failures {
			if evidence.requestID == lease.requestID {
				return false, time.Time{}
			}
		}
		st.failures = append(st.failures, transientFailureEvidence{lease.requestID, now})
		if len(st.failures) < transientFailureThreshold {
			return false, time.Time{}
		}
	}
	t.transientGeneration++
	st.generation = t.transientGeneration
	st.pending = true
	st.until = now.Add(transientIsolation)
	st.inFlight = 0
	st.active = 0
	st.successes = 0
	st.failures = nil
	return true, st.until
}

func (t *ModelCircuitTracker) RecordAttemptSuccess(lease AttemptLease) {
	t.recordAttemptSuccessAt(lease, time.Now())
}
func (t *ModelCircuitTracker) recordAttemptSuccessAt(lease AttemptLease, now time.Time) {
	if t == nil || !lease.valid {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if lease.terminal == nil || *lease.terminal {
		return
	}
	*lease.terminal = true
	st := t.transient[lease.key]
	if st == nil || st.generation != lease.generation {
		return
	}
	if st.active > 0 {
		st.active--
	}
	if !st.pending {
		st.failures = nil
		if st.active == 0 {
			delete(t.transient, lease.key)
		}
		return
	}
	if !lease.recovery || now.Before(st.until) {
		return
	}
	if st.inFlight > 0 {
		st.inFlight--
	}
	st.successes++
	if st.successes >= recoverySuccessTarget {
		delete(t.transient, lease.key)
	}
}

// transientBlocked is a read-only candidate check. The eventual outbound path
// must independently acquire a lease after all eligibility checks.
func (t *ModelCircuitTracker) transientBlocked(channelUID, keyHash, model string, now time.Time) bool {
	for _, name := range []string{"", model} {
		if name == model && name == "" {
			continue
		}
		st := t.transient[modelCircuitKey{channelUID, keyHash, name}]
		if st != nil && st.pending && (now.Before(st.until) || st.inFlight >= 1) {
			return true
		}
	}
	return false
}
