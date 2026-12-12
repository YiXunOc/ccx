package metrics

import (
	"testing"
	"time"
)

// Open only after three independent real outbound failures.
func openModelAfterThreeTransientFailures(t *testing.T, tracker *ModelCircuitTracker, channel, key, model string, at time.Time) AttemptLease {
	t.Helper()
	var last AttemptLease
	for i, id := range []string{"a", "b", "c"} {
		lease, ok := tracker.acquireAttemptAt(channel, key, model, at.Add(time.Duration(i)*time.Millisecond), id)
		if !ok {
			t.Fatalf("premature model isolation before %s", id)
		}
		tracker.recordTransientFailureAt(lease, "503", at.Add(time.Duration(i)*time.Millisecond))
		last = lease
	}
	return last
}

func TestTransientRecoveryRequiresRealLeasedAttempts(t *testing.T) {
	tkr := NewModelCircuitTracker("test")
	base := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	openModelAfterThreeTransientFailures(t, tkr, "c", "k", "m", base)
	if _, ok := tkr.acquireAttemptAt("c", "k", "m", base.Add(9*time.Second)); ok {
		t.Fatal("isolation ended before ten seconds")
	}
	later := base.Add(24 * time.Hour)
	lease, ok := tkr.acquireAttemptAt("c", "k", "m", later)
	if !ok {
		t.Fatal("first real recovery attempt rejected")
	}
	if _, ok := tkr.acquireAttemptAt("c", "k", "m", later); ok {
		t.Fatal("idle expiry unleashed concurrent recovery traffic")
	}
	tkr.releaseAttempt(lease)
	if _, ok := tkr.acquireAttemptAt("c", "k", "m", later); !ok {
		t.Fatal("cancellation did not release recovery slot")
	}
}

func TestTransientRecoveryProgressiveSuccessAndOldGenerationAfterReopen(t *testing.T) {
	tkr := NewModelCircuitTracker("test")
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	openModelAfterThreeTransientFailures(t, tkr, "c", "k", "m", now)
	a, ok := tkr.acquireAttemptAt("c", "k", "m", now.Add(11*time.Second))
	if !ok {
		t.Fatal("recovery request blocked")
	}
	tkr.recordAttemptSuccessAt(a, now.Add(11*time.Second))
	b, ok := tkr.acquireAttemptAt("c", "k", "m", now.Add(12*time.Second))
	if !ok {
		t.Fatal("second recovery request blocked")
	}
	if _, ok := tkr.acquireAttemptAt("c", "k", "m", now.Add(12*time.Second)); ok {
		t.Fatal("one success prematurely removed gate")
	}
	tkr.recordAttemptSuccessAt(b, now.Add(12*time.Second))
	if _, ok := tkr.acquireAttemptAt("c", "k", "m", now.Add(12*time.Second)); !ok {
		t.Fatal("two successes did not restore normal traffic")
	}
	// Reopening a new circuit must not reuse the generation of an ancient attempt.
	openModelAfterThreeTransientFailures(t, tkr, "c", "k", "m", now.Add(13*time.Second))
	tkr.recordAttemptSuccessAt(a, now.Add(24*time.Second))
	tkr.recordAttemptSuccessAt(a, now.Add(24*time.Second))
	if _, ok := tkr.acquireAttemptAt("c", "k", "m", now.Add(14*time.Second)); ok {
		t.Fatal("old recovery lease cleared the second isolation")
	}
}

func TestTransientRecoveryChannelGateIsReadOnlyAndCleanupDropsTransient(t *testing.T) {
	tkr := NewModelCircuitTracker("test")
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	openModelAfterThreeTransientFailures(t, tkr, "c", "k", "m", now)
	if !tkr.channelModelCircuitOpenAt("c", []string{"k"}, "m", now.Add(time.Second)) {
		t.Fatal("channel candidate gate should see isolation")
	}
	later := now.Add(11 * time.Second)
	for i := 0; i < 3; i++ {
		if tkr.channelModelCircuitOpenAt("c", []string{"k"}, "m", later) {
			t.Fatal("idle expiry should expose a candidate without acquiring its recovery slot")
		}
	}
	lease, ok := tkr.acquireAttemptAt("c", "k", "m", later)
	if !ok {
		t.Fatal("candidate checks consumed recovery capacity")
	}
	if !tkr.channelModelCircuitOpenAt("c", []string{"k"}, "m", later) {
		t.Fatal("in-flight recovery should block other candidates")
	}
	tkr.DeleteByChannelUID("c")
	if !tkr.isAvailableAt("c", "k", "m", now.Add(time.Second)) {
		t.Fatal("deleted channel retained transient state")
	}
	tkr.releaseAttempt(lease)
}

func TestTransientRecoveryDeleteKeyDropsOnlyMatchingTransientState(t *testing.T) {
	tkr := NewModelCircuitTracker("test")
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	for _, key := range []string{"a", "b"} {
		openModelAfterThreeTransientFailures(t, tkr, "c", key, "m", now)
	}
	tkr.DeleteByChannelUIDAndKeyHash("c", "a")
	if !tkr.isAvailableAt("c", "a", "m", now.Add(time.Second)) {
		t.Fatal("removed key retained transient isolation")
	}
	if tkr.isAvailableAt("c", "b", "m", now.Add(time.Second)) {
		t.Fatal("removing one key cleared another key's isolation")
	}
}

func TestTransientRecoveryDoesNotRetainHealthyAttempts(t *testing.T) {
	tkr := NewModelCircuitTracker("test")
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	first, _ := tkr.acquireAttemptAt("c", "k", "m", now)
	second, _ := tkr.acquireAttemptAt("c", "k", "m", now)
	tkr.recordAttemptSuccessAt(first, now)
	if len(tkr.transient) != 1 {
		t.Fatal("other outbound attempt still needs a generation")
	}
	tkr.releaseAttempt(second)
	if len(tkr.transient) != 0 {
		t.Fatalf("healthy attempts leaked %d transient entries", len(tkr.transient))
	}
}

func TestTransientRecoveryOnlyCountsOneTerminalResultPerLease(t *testing.T) {
	tkr := NewModelCircuitTracker("test")
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	openModelAfterThreeTransientFailures(t, tkr, "c", "k", "m", now)
	a, _ := tkr.acquireAttemptAt("c", "k", "m", now.Add(11*time.Second))
	tkr.recordAttemptSuccessAt(a, now.Add(11*time.Second))
	tkr.recordAttemptSuccessAt(a, now.Add(11*time.Second))
	b, ok := tkr.acquireAttemptAt("c", "k", "m", now.Add(12*time.Second))
	if !ok {
		t.Fatal("second recovery attempt blocked")
	}
	if _, ok := tkr.acquireAttemptAt("c", "k", "m", now.Add(12*time.Second)); ok {
		t.Fatal("duplicate completion restored unrestricted traffic")
	}
	tkr.releaseAttempt(b)
}

func TestTransientRecoveryRejectsOldCompletionAndSameGenerationFailure(t *testing.T) {
	tkr := NewModelCircuitTracker("test")
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	second, _ := tkr.acquireAttemptAt("c", "k", "m", now)
	first, _ := tkr.acquireAttemptAt("c", "k", "m", now, "trigger-a")
	tkr.recordTransientFailureAt(first, "503", now)
	third, _ := tkr.acquireAttemptAt("c", "k", "m", now, "trigger-b")
	tkr.recordTransientFailureAt(third, "503", now)
	trigger, _ := tkr.acquireAttemptAt("c", "k", "m", now, "trigger-c")
	_, firstUntil := tkr.recordTransientFailureAt(trigger, "503", now)
	_, sameUntil := tkr.recordTransientFailureAt(second, "503", now.Add(time.Second))
	if !sameUntil.Equal(firstUntil) {
		t.Fatalf("same generation extended isolation: %v vs %v", sameUntil, firstUntil)
	}
	tkr.recordAttemptSuccessAt(second, now.Add(11*time.Second))
	recovery, ok := tkr.acquireAttemptAt("c", "k", "m", now.Add(11*time.Second))
	if !ok {
		t.Fatal("old success incorrectly changed recovery gate")
	}
	if _, ok := tkr.acquireAttemptAt("c", "k", "m", now.Add(11*time.Second)); ok {
		t.Fatal("old success cleared isolation")
	}
	tkr.recordTransientFailureAt(recovery, "503", now.Add(11*time.Second))
	if _, ok := tkr.acquireAttemptAt("c", "k", "m", now.Add(12*time.Second)); ok {
		t.Fatal("failed recovery should isolate again")
	}
}
