package metrics

import (
	"testing"
	"time"
)

func TestTransientModelThreeDistinctRequestsWithinWindow(t *testing.T) {
	tracker := NewModelCircuitTracker("test")
	start := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	fail := func(at time.Time, id string) bool {
		t.Helper()
		lease, ok := tracker.acquireAttemptAt("channel", "key", "model", at, id)
		if !ok {
			t.Fatalf("request %s was blocked before threshold", id)
		}
		opened, _ := tracker.recordTransientFailureAt(lease, "503", at)
		return opened
	}
	if fail(start, "req-a") || fail(start.Add(time.Second), "req-a") || fail(start.Add(2*time.Second), "req-b") {
		t.Fatal("same request retry or second independent failure opened circuit")
	}
	if !fail(start.Add(3*time.Second), "req-c") {
		t.Fatal("third independent failure did not open circuit")
	}
	if _, ok := tracker.acquireAttemptAt("channel", "key", "model", start.Add(4*time.Second), "req-d"); ok {
		t.Fatal("10s isolation did not block")
	}
	if _, ok := tracker.acquireAttemptAt("channel", "key", "model", start.Add(14*time.Second), "req-d"); !ok {
		t.Fatal("recovery trial not admitted")
	}
}

func TestTransientModelSuccessAndExpiredEvidenceReset(t *testing.T) {
	tracker := NewModelCircuitTracker("test")
	start := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	one := func(at time.Time, id string) bool {
		t.Helper()
		lease, ok := tracker.acquireAttemptAt("channel", "key", "model", at, id)
		if !ok {
			t.Fatal("premature isolation")
		}
		opened, _ := tracker.recordTransientFailureAt(lease, "503", at)
		return opened
	}
	one(start, "a")
	lease, ok := tracker.acquireAttemptAt("channel", "key", "model", start.Add(time.Second), "success")
	if !ok {
		t.Fatal("success attempt rejected")
	}
	tracker.recordAttemptSuccessAt(lease, start.Add(time.Second))
	if one(start.Add(2*time.Second), "b") || one(start.Add(3*time.Second), "c") {
		t.Fatal("success did not clear streak")
	}
	tracker2 := NewModelCircuitTracker("test")
	for i, at := range []time.Time{start, start.Add(6 * time.Minute), start.Add(6*time.Minute + time.Second)} {
		lease, ok := tracker2.acquireAttemptAt("channel", "key", "model", at, string(rune('a'+i)))
		if !ok {
			t.Fatal("expired evidence blocked")
		}
		opened, _ := tracker2.recordTransientFailureAt(lease, "503", at)
		if opened {
			t.Fatal("expired evidence counted toward threshold")
		}
	}
}

func TestTransientModelCleanupDropsIdleEvidenceButRetainsActiveAttempt(t *testing.T) {
	tracker := NewModelCircuitTracker("test")
	start := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	lease, ok := tracker.acquireAttemptAt("idle", "key", "model", start, "first")
	if !ok {
		t.Fatal("first attempt denied")
	}
	tracker.recordTransientFailureAt(lease, "503", start)
	active, ok := tracker.acquireAttemptAt("active", "key", "model", start, "pending")
	if !ok {
		t.Fatal("active attempt denied")
	}
	tracker.cleanupAt(start.Add(6 * time.Minute))
	if _, exists := tracker.transient[modelCircuitKey{"idle", "key", "model"}]; exists {
		t.Fatal("idle expired evidence leaked")
	}
	if !tracker.ValidateAttempt(active) {
		t.Fatal("active attempt invalidated by cleanup")
	}
	tracker.releaseAttempt(active)
}
