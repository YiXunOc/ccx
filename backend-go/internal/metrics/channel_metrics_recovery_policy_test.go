package metrics

import (
	"database/sql"
	"testing"
	"time"
)

func TestKeyRecoveryIdentityMigrationRetainsPolicyAndDeadline(t *testing.T) {
	store, err := NewSQLiteStore(&SQLiteStoreConfig{DBPath: t.TempDir() + "/migration.db"})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	due := time.Now().Add(17 * time.Minute).Truncate(time.Second)
	if err := store.UpsertCircuitState(PersistentCircuitState{MetricsKey: "legacy", BaseURL: "https://old.example", KeyMask: "***", APIType: "messages", CircuitState: "open", NextRetryAt: &due, RecoveryPolicy: true}); err != nil {
		t.Fatal(err)
	}
	tx, err := store.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	_, _, err = migrateCircuitStatesTx(tx, map[string]map[string]metricsKeyMigrationCandidates{"messages": {"legacy": {Primary: metricsKeyMigrationTarget{MetricsKey: "identity", BaseURL: "https://new.example"}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var flag int
	var timestamp sql.NullInt64
	if err := store.db.QueryRow("SELECT recovery_policy, next_retry_at FROM circuit_states WHERE metrics_key = 'identity'").Scan(&flag, &timestamp); err != nil {
		t.Fatal(err)
	}
	if flag != 1 || !timestamp.Valid || timestamp.Int64 != due.Unix() {
		t.Fatalf("migration lost recovery policy/deadline: flag=%d retry=%v", flag, timestamp)
	}
}

func TestRecoveryPolicyPersistencePreservesLegacyDeadlineAndRestartsPending(t *testing.T) {
	store, err := NewSQLiteStore(&SQLiteStoreConfig{DBPath: t.TempDir() + "/metrics.db"})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	url, key, service := "https://recover.example", "sk-persist", "claude"
	identity := GenerateMetricsIdentityKey(url, key, service)
	deadline := time.Now().Add(47 * time.Minute).Truncate(time.Second)
	if err := store.UpsertCircuitState(PersistentCircuitState{MetricsKey: identity, BaseURL: url, KeyMask: "***", APIType: "messages", CircuitState: "open", NextRetryAt: &deadline, BackoffLevel: 4}); err != nil {
		t.Fatal(err)
	}
	m := NewMetricsManagerWithPersistence(10, 0.5, store, "messages")
	defer m.Stop()
	state := m.GetKeyMetrics(url, key, service)
	if state == nil || state.NextRetryAt == nil || !state.NextRetryAt.Equal(deadline) {
		t.Fatalf("legacy deadline changed: %+v", state)
	}
	if _, ok := m.AcquireKeyRecoveryLease(url, key, service); ok {
		t.Fatal("legacy open deadline bypassed")
	}
	persisted, err := store.LoadCircuitStates("messages")
	if err != nil {
		t.Fatal(err)
	}
	if !persisted[identity].NextRetryAt.Equal(deadline) {
		t.Fatal("read/acquire silently rewrote legacy deadline")
	}
	if persisted[identity].RecoveryPolicy {
		t.Fatal("legacy row was rewritten without a state transition")
	}
	m.mu.Lock()
	km := m.getFirstMatchingMetricsLocked(url, key, service)
	due := time.Now().Add(-time.Second)
	km.NextRetryAt = &due
	m.mu.Unlock()
	trial, ok := m.AcquireKeyRecoveryLease(url, key, service)
	if !ok {
		t.Fatal("due legacy state not admitted")
	}
	persisted, err = store.LoadCircuitStates("messages")
	if err != nil {
		t.Fatal(err)
	}
	if !persisted[identity].RecoveryPolicy {
		t.Fatal("pending state lost its new-policy marker on disk")
	}
	m2 := NewMetricsManagerWithPersistence(10, 0.5, store, "messages")
	defer m2.Stop()
	if got := m2.GetKeyCircuitState(url, key, service); got != CircuitStateHalfOpen {
		t.Fatalf("restart state = %s", got)
	}
	if _, ok := m2.AcquireKeyRecoveryLease(url, key, service); !ok {
		t.Fatal("restart pending must permit fresh real attempt")
	}
	m.SettleKeyRecoveryLease(trial, true, FailureClassNone)
	if got := m2.GetKeyCircuitState(url, key, service); got != CircuitStateHalfOpen {
		t.Fatalf("prior process altered restarted state: %s", got)
	}
}

func openKeyAfterThreeTransientFailures(t *testing.T, m *MetricsManager, url, key, service string) KeyRecoveryLease {
	t.Helper()
	var last KeyRecoveryLease
	for _, id := range []string{"failure-1", "failure-2", "failure-3"} {
		lease, ok := m.AcquireKeyRecoveryLease(url, key, service, id, "")
		if !ok {
			t.Fatalf("premature key isolation before %s", id)
		}
		m.SettleKeyRecoveryLease(lease, false, FailureClassTransient)
		last = lease
	}
	return last
}

func TestKeyRecoveryLeaseWaitsForRealRequestAndRejectsStaleGeneration(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	url, key, service := "https://recover.example", "sk-recover", "claude"
	first := openKeyAfterThreeTransientFailures(t, m, url, key, service)
	state := m.GetKeyMetrics(url, key, service)
	if state.CircuitState != CircuitStateOpen || state.NextRetryAt == nil {
		t.Fatalf("first transient failure must isolate: %+v", state)
	}
	if delay := time.Until(*state.NextRetryAt); delay < 9*time.Second || delay > 11*time.Second {
		t.Fatalf("want fixed 10s isolation, got %s", delay)
	}
	if _, ok := m.AcquireKeyRecoveryLease(url, key, service); ok {
		t.Fatal("open key admitted another request")
	}
	m.mu.Lock()
	km := m.getFirstMatchingMetricsLocked(url, key, service)
	due := time.Now().Add(-time.Second)
	km.NextRetryAt = &due
	m.mu.Unlock()
	m.recoverExpiredCircuitBreakers()
	if got := m.GetKeyCircuitState(url, key, service); got != CircuitStateHalfOpen {
		t.Fatalf("idle recovery state = %s", got)
	}
	// An old non-leased result and legacy release cannot resolve the pending generation.
	m.RecordSuccess(url, key, service, "")
	m.ReleaseProbe(url, key, service)
	if got := m.GetKeyCircuitState(url, key, service); got != CircuitStateHalfOpen {
		t.Fatalf("observation changed pending state to %s", got)
	}
	trial, ok := m.AcquireKeyRecoveryLease(url, key, service)
	if !ok {
		t.Fatal("first real request after cooldown should reserve trial")
	}
	if _, ok := m.AcquireKeyRecoveryLease(url, key, service); ok {
		t.Fatal("concurrent trial admitted")
	}
	m.SettleKeyRecoveryLease(first, true, FailureClassNone)
	m.ReleaseProbe(url, key, service)
	if _, ok := m.AcquireKeyRecoveryLease(url, key, service); ok {
		t.Fatal("stale settlement/release freed trial")
	}
	m.SettleKeyRecoveryLease(trial, false, FailureClassTransient)
	state = m.GetKeyMetrics(url, key, service)
	if state.CircuitState != CircuitStateOpen || state.NextRetryAt == nil {
		t.Fatalf("failed trial must start new cooldown: %+v", state)
	}
	m.SettleKeyRecoveryLease(trial, false, FailureClassTransient)
	if after := m.GetKeyMetrics(url, key, service); !after.NextRetryAt.Equal(*state.NextRetryAt) {
		t.Fatal("duplicate failure extended cooldown")
	}
}

func TestKeyRecoveryProgressiveSuccessClearsOldBreakerEvidence(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	url, key, service := "https://progress.example", "sk-progress", "claude"
	m.RecordFailureWithClass(url, key, service, "", FailureClassRetryable)
	openKeyAfterThreeTransientFailures(t, m, url, key, service)
	m.mu.Lock()
	km := m.getFirstMatchingMetricsLocked(url, key, service)
	due := time.Now().Add(-time.Second)
	km.NextRetryAt = &due
	m.mu.Unlock()
	trial1, ok := m.AcquireKeyRecoveryLease(url, key, service)
	if !ok {
		t.Fatal("first trial")
	}
	m.SettleKeyRecoveryLease(trial1, true, FailureClassNone)
	if got := m.GetKeyCircuitState(url, key, service); got != CircuitStateHalfOpen {
		t.Fatalf("one success closed circuit: %s", got)
	}
	trial2, ok := m.AcquireKeyRecoveryLease(url, key, service)
	if !ok {
		t.Fatal("second trial")
	}
	m.SettleKeyRecoveryLease(trial2, true, FailureClassNone)
	if got := m.GetKeyCircuitState(url, key, service); got != CircuitStateClosed {
		t.Fatalf("two successes did not close: %s", got)
	}
	if rate := m.CalculateKeyFailureRate(url, key, service); rate != 0 {
		t.Fatalf("pre-recovery evidence still affects routing: %v", rate)
	}
}

func TestKeyRecoveryLeaseDoesNotBypassLegacyIdentityVariant(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	url, key, service := "https://variant.example/v1/", "sk-variant", "claude"
	canonical := m.metricsIdentityKey(url, key, service)
	var legacy string
	for _, candidate := range m.metricsLookupKeys(url, key, service) {
		if candidate != canonical {
			legacy = candidate
			break
		}
	}
	if legacy == "" {
		t.Fatal("fixture must have a legacy identity variant")
	}
	m.mu.Lock()
	km := m.getOrCreateKeyLocked(url, legacy, "***")
	m.getOrCreateKeyLocked(url, canonical, "***")
	next := time.Now().Add(time.Minute)
	km.CircuitState, km.NextRetryAt = CircuitStateOpen, &next
	m.mu.Unlock()
	if !m.ShouldSuspendKey(url, key, service) || m.GetKeyCircuitState(url, key, service) != CircuitStateOpen {
		t.Fatal("read path ignored isolated legacy identity when canonical identity exists")
	}
	if m.IsKeyHealthy(url, key, service) || m.CalculateKeyFailureRate(url, key, service) != 1 {
		t.Fatal("health/rate read path ignored isolated legacy identity")
	}
	if m.IsChannelHealthyMultiURL([]string{url}, []string{key}, service, "") || m.GetChannelCircuitStateMultiURL([]string{url}, []string{key}, service, "") != CircuitStateOpen {
		t.Fatal("channel read path ignored isolated legacy identity")
	}
	if _, ok := m.AcquireKeyRecoveryLease(url, key, service); ok {
		t.Fatal("canonical write bypassed the legacy open state")
	}
}

func TestKeyRecoveryLeaseSettlementIsExactlyOnce(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	u, k, svc := "https://once.example", "sk-once", "claude"
	lease, ok := m.AcquireKeyRecoveryLease(u, k, svc)
	if !ok {
		t.Fatal("closed key rejected")
	}
	copyOfLease := lease
	m.SettleKeyRecoveryLease(lease, true, FailureClassNone)
	m.SettleKeyRecoveryLease(copyOfLease, false, FailureClassTransient)
	if got := m.GetKeyCircuitState(u, k, svc); got != CircuitStateClosed {
		t.Fatalf("already settled request reopened the key: %s", got)
	}
}

func TestKeyRecoveryConcurrentFailureStillIsolatesAfterAnotherSuccess(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	u, k, svc := "https://concurrent.example", "sk-concurrent", "claude"
	successLease, ok := m.AcquireKeyRecoveryLease(u, k, svc)
	if !ok {
		t.Fatal("first outbound rejected")
	}
	failureLease, ok := m.AcquireKeyRecoveryLease(u, k, svc)
	if !ok {
		t.Fatal("concurrent outbound rejected")
	}
	m.SettleKeyRecoveryLease(successLease, true, FailureClassNone)
	m.SettleKeyRecoveryLease(failureLease, false, FailureClassTransient)
	if got := m.GetKeyCircuitState(u, k, svc); got != CircuitStateClosed {
		t.Fatalf("one failure isolated key: %s", got)
	}
	for i := 0; i < 2; i++ {
		lease, allowed := m.AcquireKeyRecoveryLease(u, k, svc)
		if !allowed {
			t.Fatal("premature isolation")
		}
		m.SettleKeyRecoveryLease(lease, false, FailureClassTransient)
	}
	if got := m.GetKeyCircuitState(u, k, svc); got != CircuitStateOpen {
		t.Fatalf("concurrent transient failure was discarded: %s", got)
	}
	before := m.GetKeyMetrics(u, k, svc).NextRetryAt
	m.SettleKeyRecoveryLease(failureLease, false, FailureClassTransient)
	if after := m.GetKeyMetrics(u, k, svc).NextRetryAt; !after.Equal(*before) {
		t.Fatal("duplicate concurrent failure extended isolation")
	}
}

func TestKeyRecoveryUnknownFinalizeCannotResolveNewGeneration(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	u, k, svc := "https://unknown.example", "sk-unknown", "claude"
	openKeyAfterThreeTransientFailures(t, m, u, k, svc)
	m.mu.Lock()
	km := m.getFirstMatchingMetricsLocked(u, k, svc)
	due := time.Now().Add(-time.Second)
	km.NextRetryAt = &due
	m.mu.Unlock()
	trial, ok := m.AcquireKeyRecoveryLease(u, k, svc)
	if !ok {
		t.Fatal("pending trial rejected")
	}
	beforeCount := m.GetKeyMetrics(u, k, svc).RequestCount
	m.RecordRequestFinalizeOutcome(u, k, svc, 999999, true, FailureClassNone, nil)
	if got := m.GetKeyMetrics(u, k, svc).RequestCount; got != beforeCount {
		t.Fatalf("orphan finalize fabricated a request: %d -> %d", beforeCount, got)
	}
	if got := m.GetKeyCircuitState(u, k, svc); got != CircuitStateHalfOpen {
		t.Fatalf("orphan success closed pending: %s", got)
	}
	m.SettleKeyRecoveryLease(trial, false, FailureClassTransient)
	if got := m.GetKeyCircuitState(u, k, svc); got != CircuitStateOpen {
		t.Fatalf("trial lost authority: %s", got)
	}
}

func TestKeyRecoveryTrialNonTransientFailureBreaksSuccessStreak(t *testing.T) {
	m := NewMetricsManager()
	defer m.Stop()
	u, k, svc := "https://trial-streak.example", "sk-streak", "claude"
	openKeyAfterThreeTransientFailures(t, m, u, k, svc)
	m.mu.Lock()
	km := m.getFirstMatchingMetricsLocked(u, k, svc)
	due := time.Now().Add(-time.Second)
	km.NextRetryAt = &due
	m.mu.Unlock()
	first, ok := m.AcquireKeyRecoveryLease(u, k, svc)
	if !ok {
		t.Fatal("first trial")
	}
	m.SettleKeyRecoveryLease(first, true, FailureClassNone)
	quota, ok := m.AcquireKeyRecoveryLease(u, k, svc)
	if !ok {
		t.Fatal("second trial")
	}
	m.SettleKeyRecoveryLease(quota, false, FailureClassQuota)
	last, ok := m.AcquireKeyRecoveryLease(u, k, svc)
	if !ok {
		t.Fatal("third trial")
	}
	m.SettleKeyRecoveryLease(last, true, FailureClassNone)
	if got := m.GetKeyCircuitState(u, k, svc); got != CircuitStateHalfOpen {
		t.Fatalf("success-quota-success closed pending circuit: %s", got)
	}
}

func TestKeyRecoveryLeaseIgnoresUnqualifiedFailures(t *testing.T) {
	for _, class := range []FailureClass{FailureClassRetryable, FailureClassOverloaded, FailureClassQuota, FailureClassNonRetryable, FailureClassNone} {
		t.Run(string(class), func(t *testing.T) {
			m := NewMetricsManager()
			defer m.Stop()
			u, k, svc := "https://class.example", "sk-class", "claude"
			lease, ok := m.AcquireKeyRecoveryLease(u, k, svc)
			if !ok {
				t.Fatal("closed key rejected")
			}
			m.SettleKeyRecoveryLease(lease, false, class)
			if got := m.GetKeyCircuitState(u, k, svc); got != CircuitStateClosed {
				t.Fatalf("unqualified %q failure isolated key: %s", class, got)
			}
		})
	}
}
