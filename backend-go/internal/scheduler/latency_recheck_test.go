package scheduler

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
)

func TestLatencyRecheckBudgetSurvivesRestartAndCapsSpend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	makeScheduler := func() (*ChannelScheduler, func()) {
		t.Helper()
		cm, err := config.NewConfigManager(path, "")
		if err != nil {
			t.Fatal(err)
		}
		cm.ReloadFromMemory(&config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyRecheckDailyBudgetUSD: 0.002}})
		return NewChannelScheduler(cm, nil, nil, nil, nil, nil, nil, nil), func() { _ = cm.Close() }
	}
	at := time.Date(2026, 12, 24, 8, 0, 0, 0, time.UTC)
	s, closeFirst := makeScheduler()
	if !s.ReserveLatencyRecheck("first", 0.001, at) {
		t.Fatal("first reservation rejected")
	}
	if s.ReserveLatencyRecheck("second", 0.0011, at) {
		t.Fatal("reservation over daily budget accepted")
	}
	closeFirst() // Simulate process exit without settling the first outbound attempt.

	s, closeSecond := makeScheduler()
	defer closeSecond()
	if s.ReserveLatencyRecheck("second", 0.0011, at.Add(time.Minute)) {
		t.Fatal("restart erased outstanding spend")
	}
	if !s.ReserveLatencyRecheck("second", 0.001, at.Add(time.Minute)) {
		t.Fatal("remaining budget could not be reserved")
	}
	if s.ReserveLatencyRecheck("third", 0.000001, at.Add(time.Minute)) {
		t.Fatal("daily budget exceeded")
	}
	var ledger recheckDailyState
	data, err := os.ReadFile(filepath.Join(filepath.Dir(path), "latency-recheck-budget.json"))
	if err != nil || json.Unmarshal(data, &ledger) != nil {
		t.Fatalf("budget ledger missing or invalid: %v", err)
	}
	if ledger.Reserved != 2000 || ledger.PendingOrFailed != 2 {
		t.Fatalf("unexpected persisted budget: %+v", ledger)
	}
}

func TestLatencyRecheckFailureSlotsAndNeutralCompletion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	cm, err := config.NewConfigManager(path, "")
	if err != nil {
		t.Fatal(err)
	}
	defer cm.Close()
	cm.ReloadFromMemory(&config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyRecheckDailyBudgetUSD: 1}})
	s := NewChannelScheduler(cm, nil, nil, nil, nil, nil, nil, nil)
	at := time.Date(2026, 12, 24, 8, 0, 0, 0, time.UTC)
	for i := 0; i < recheckDailyFailureLimit; i++ {
		uid := string(rune('a' + i))
		if !s.ReserveLatencyRecheck(uid, 0.001, at) {
			t.Fatalf("failed to reserve slot %d", i)
		}
		s.FinishLatencyRecheck(uid, false, at, at.Add(time.Second))
	}
	if s.ReserveLatencyRecheck("extra", 0.001, at.Add(time.Minute)) {
		t.Fatal("failed-attempt limit exceeded")
	}
	// A completed attempt (including caller limit/cancel classified as neutral)
	// releases a failure slot, but must not refund its spent budget.
	s2path := filepath.Join(t.TempDir(), "config.json")
	cm2, err := config.NewConfigManager(s2path, "")
	if err != nil {
		t.Fatal(err)
	}
	defer cm2.Close()
	cm2.ReloadFromMemory(&config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyRecheckDailyBudgetUSD: 0.001}})
	s2 := NewChannelScheduler(cm2, nil, nil, nil, nil, nil, nil, nil)
	if !s2.ReserveLatencyRecheck("neutral", 0.001, at) {
		t.Fatal("neutral reservation rejected")
	}
	s2.FinishLatencyRecheck("neutral", true, at, at.Add(time.Second))
	if s2.ReserveLatencyRecheck("extra", 0.001, at.Add(time.Minute)) {
		t.Fatal("completed attempt refunded spend")
	}
}
func TestLatencyRecheckSingleInflight(t *testing.T) {
	cm, err := config.NewConfigManager(filepath.Join(t.TempDir(), "config.json"), "")
	if err != nil {
		t.Fatal(err)
	}
	defer cm.Close()
	cm.ReloadFromMemory(&config.Config{AutopilotRouting: config.AutopilotRoutingConfig{LatencyRecheckDailyBudgetUSD: 1}})
	s := NewChannelScheduler(cm, nil, nil, nil, nil, nil, nil, nil)
	at := time.Now()
	if !s.ReserveLatencyRecheck("first", 0.01, at) || s.ReserveLatencyRecheck("second", 0.01, at) {
		t.Fatal("concurrent trial escaped cap")
	}
	s.FinishLatencyRecheck("first", true, at, at)
	if !s.ReserveLatencyRecheck("second", 0.01, at) {
		t.Fatal("completed reservation kept slot")
	}
}
