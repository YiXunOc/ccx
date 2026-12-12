package metrics

import (
	"fmt"
	"testing"
	"time"
)

func TestKeyTransientRequiresThreeDistinctRequests(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	url, key, service := "https://three.example", "sk-three", "openai"
	for _, tc := range []struct {
		id, model string
		open      bool
	}{
		{"a", "m1", false}, {"a", "m1", false}, {"b", "m2", false}, {"c", "m3", true},
	} {
		lease, ok := m.AcquireKeyRecoveryLease(url, key, service, tc.id, tc.model)
		if !ok {
			t.Fatalf("request %s rejected before threshold", tc.id)
		}
		m.SettleKeyRecoveryLease(lease, false, FailureClassTransient)
		got := m.GetKeyCircuitState(url, key, service) == CircuitStateOpen
		if got != tc.open {
			t.Fatalf("request %s: key open=%t, want %t", tc.id, got, tc.open)
		}
	}
	if _, ok := m.AcquireKeyRecoveryLease(url, key, service, "d", "m1"); ok {
		t.Fatal("open key admitted request")
	}
	state := m.GetKeyMetrics(url, key, service)
	if delta := time.Until(*state.NextRetryAt); delta < 9*time.Second || delta > 11*time.Second {
		t.Fatalf("cooldown=%s, want 10s", delta)
	}
}

func TestKeyTransientSingleModelNeverOpensEntireKey(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	for _, id := range []string{"a", "b", "c"} {
		lease, ok := m.AcquireKeyRecoveryLease("https://single.example", "sk-single", "openai", id, "m1")
		if !ok {
			t.Fatal("single model fault rejected key")
		}
		m.SettleKeyRecoveryLease(lease, false, FailureClassTransient)
	}
	if got := m.GetKeyCircuitState("https://single.example", "sk-single", "openai"); got != CircuitStateClosed {
		t.Fatalf("single-model fault opened key: %s", got)
	}
}

func TestKeyTransientEvidenceBoundedForSingleModel(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	url, key, service := "https://bounded.example", "sk-bounded", "openai"
	for i := 0; i < 100; i++ {
		lease, ok := m.AcquireKeyRecoveryLease(url, key, service, fmt.Sprintf("request-%d", i), "model")
		if !ok {
			t.Fatalf("single-model failure %d opened entire key", i)
		}
		m.SettleKeyRecoveryLease(lease, false, FailureClassTransient)
	}
	m.mu.RLock()
	evidence := len(m.getFirstMatchingMetricsLocked(url, key, service).transientFailures)
	m.mu.RUnlock()
	if evidence > transientFailureThreshold {
		t.Fatalf("retained %d failure IDs; want at most %d", evidence, transientFailureThreshold)
	}
}

func TestKeyTransientSuccessResetsStreak(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	url, key, service := "https://reset.example", "sk-reset", "openai"
	for _, tc := range []struct {
		id, model string
		success   bool
	}{{"a", "m1", false}, {"ok", "m2", true}, {"b", "m2", false}, {"c", "m3", false}} {
		lease, ok := m.AcquireKeyRecoveryLease(url, key, service, tc.id, tc.model)
		if !ok {
			t.Fatal("key rejected before third consecutive failure")
		}
		m.SettleKeyRecoveryLease(lease, tc.success, FailureClassTransient)
	}
	if got := m.GetKeyCircuitState(url, key, service); got != CircuitStateClosed {
		t.Fatalf("success failed to reset streak: %s", got)
	}
}

func TestKeyRecoveryClearsPriorTransientEvidence(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	url, key, service := "https://recovered.example", "sk-recovered", "openai"
	for i, model := range []string{"a", "b", "c"} {
		lease, ok := m.AcquireKeyRecoveryLease(url, key, service, fmt.Sprintf("before-%d", i), model)
		if !ok {
			t.Fatal("premature isolation")
		}
		m.SettleKeyRecoveryLease(lease, false, FailureClassTransient)
	}
	m.mu.Lock()
	km := m.getFirstMatchingMetricsLocked(url, key, service)
	due := time.Now().Add(-time.Second)
	km.NextRetryAt = &due
	m.mu.Unlock()
	for i := 0; i < 2; i++ {
		lease, ok := m.AcquireKeyRecoveryLease(url, key, service, fmt.Sprintf("probe-%d", i), "a")
		if !ok {
			t.Fatal("recovery probe denied")
		}
		m.SettleKeyRecoveryLease(lease, true, FailureClassNone)
	}
	if got := m.GetKeyCircuitState(url, key, service); got != CircuitStateClosed {
		t.Fatalf("recovery state=%s", got)
	}
	for i, model := range []string{"a", "b"} {
		lease, ok := m.AcquireKeyRecoveryLease(url, key, service, fmt.Sprintf("after-%d", i), model)
		if !ok {
			t.Fatal("new request denied after recovery")
		}
		m.SettleKeyRecoveryLease(lease, false, FailureClassTransient)
		if got := m.GetKeyCircuitState(url, key, service); got != CircuitStateClosed {
			t.Fatalf("after %d failures reopened key: %s", i+1, got)
		}
	}
}
