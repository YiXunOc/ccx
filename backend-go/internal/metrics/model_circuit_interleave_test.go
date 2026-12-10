package metrics

import "testing"

func TestKeyAttemptRecheckRejectsIsolationOpenedAfterAdmission(t *testing.T) {
	manager := NewMetricsManager()
	defer manager.Stop()
	base, key, service := "https://example.test", "sk-interleave", "responses"
	old, ok := manager.AcquireKeyRecoveryLease(base, key, service)
	if !ok {
		t.Fatal("initial admission denied")
	}
	other, ok := manager.AcquireKeyRecoveryLease(base, key, service)
	if !ok {
		t.Fatal("concurrent admission denied")
	}
	manager.SettleKeyRecoveryLease(other, false, FailureClassTransient)
	if manager.ValidateKeyRecoveryLease(old) {
		t.Fatal("stale key lease sent after isolation")
	}
	manager.SettleKeyRecoveryLease(old, false, FailureClassNone)
}

func TestModelAttemptRecheckRejectsIsolationOpenedDuringKeyAcquisition(t *testing.T) {
	tracker := NewModelCircuitTracker("test")
	hash := ModelCircuitKeyHash("sk-interleave")
	old, ok := tracker.AcquireAttempt("ch", hash, "physical")
	if !ok {
		t.Fatal("first attempt denied")
	}
	concurrent, ok := tracker.AcquireAttempt("ch", hash, "physical")
	if !ok {
		t.Fatal("second attempt denied before isolation")
	}
	manager := NewMetricsManager()
	defer manager.Stop()
	key, ok := manager.AcquireKeyRecoveryLease("https://example.test", "sk-interleave", "responses")
	if !ok {
		t.Fatal("key admission denied before isolation")
	}
	defer manager.SettleKeyRecoveryLease(key, false, FailureClassNone)
	tracker.RecordTransientFailure(concurrent, "502")
	if tracker.ValidateAttempt(old) {
		t.Fatal("stale model lease sent after other attempt opened isolation")
	}
	tracker.ReleaseAttempt(old)
	if _, ok := tracker.AcquireAttempt("ch", hash, "physical"); ok {
		t.Fatal("stale release cleared new isolation")
	}
}
