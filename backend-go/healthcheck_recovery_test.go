package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/healthcheck"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/utils"
)

func TestHealthCheckFailureCallbackObservesWithoutDecidingRecovery(t *testing.T) {
	const key, uid, model = "test-healthcheck-key", "ch-healthcheck-test", "probe-model"
	for _, tc := range []struct{ level, model string }{{"l1", ""}, {"l2", model}} {
		t.Run(tc.level, func(t *testing.T) {
			mm := metrics.NewMetricsManager()
			sch := scheduler.NewChannelScheduler(nil, mm, metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), nil, nil)
			cfg := config.Config{Upstream: []config.UpstreamConfig{{ChannelUID: uid, Name: "probe", BaseURL: "https://probe.example", APIKeys: []string{key}, ServiceType: "claude"}}}
			baseURL := cfg.Upstream[0].BaseURL
			tracker := mm.ModelCircuit()
			for _, id := range []string{"model-failure-1", "model-failure-2", "model-failure-3"} {
				lease, ok := tracker.AcquireAttempt(uid, metrics.ModelCircuitKeyHash(key), model, id)
				if !ok {
					t.Fatalf("model isolated before %s", id)
				}
				tracker.RecordTransientFailure(lease, "503")
			}
			if !tracker.ChannelModelCircuitOpen(uid, []string{metrics.ModelCircuitKeyHash(key)}, model) {
				t.Fatal("model isolation not set")
			}
			// A real outbound failure creates a Key isolation; a keepalive must not extend it.
			for _, failure := range []struct{ id, model string }{
				{"key-failure-1", "model-a"}, {"key-failure-2", "model-b"}, {"key-failure-3", "model-c"},
			} {
				lease, ok := mm.AcquireKeyRecoveryLease(baseURL, key, "claude", failure.id, failure.model)
				if !ok {
					t.Fatalf("key isolated before %s", failure.id)
				}
				mm.SettleKeyRecoveryLease(lease, false, metrics.FailureClassTransient)
			}
			before := mm.GetKeyMetrics(baseURL, key, "claude")
			if before.NextRetryAt == nil {
				t.Fatal("key isolation not set")
			}
			record := newHealthCheckFailureRecorder(sch, func() config.Config { return cfg })
			record("messages", 0, baseURL, key, "claude", tc.model, "upstream 503")
			after := mm.GetKeyMetrics(baseURL, key, "claude")
			if after.CircuitState != before.CircuitState || !after.NextRetryAt.Equal(*before.NextRetryAt) || after.RequestCount != before.RequestCount || after.FailureCount != before.FailureCount {
				t.Fatalf("keepalive changed Key breaker: before=%+v after=%+v", before, after)
			}
			if !tracker.ChannelModelCircuitOpen(uid, []string{metrics.ModelCircuitKeyHash(key)}, model) {
				t.Fatal("keepalive cleared model recovery pending")
			}
			logs := sch.GetChannelLogStore(scheduler.ChannelKindMessages).Get(metrics.GenerateMetricsIdentityKey(baseURL, key, "claude"))
			if len(logs) != 1 || logs[0].RequestSource != metrics.RequestSourceHealthCheck || logs[0].Model != tc.model || logs[0].Success {
				t.Fatalf("keepalive failure log missing: %+v", logs)
			}
		})
	}
}

func TestHealthCheckManagerKeepsL1L2ObservationsWithoutBreakerVerdict(t *testing.T) {
	const key, uid, model = "test-manager-health-key", "ch-manager-health", "probe-model"
	for _, level := range []string{"l1", "l2"} {
		t.Run(level, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"unavailable"}`))
			}))
			defer server.Close()
			verify := level == "l2"
			upstream := config.UpstreamConfig{
				ChannelUID: uid, Name: "probe", BaseURL: server.URL,
				APIKeys: []string{key}, ServiceType: "claude", Status: "active",
				HealthCheck: &config.ChannelHealthCheckConfig{VerifyRealCall: &verify, VerifyModel: model},
			}
			cfg := config.Config{Upstream: []config.UpstreamConfig{upstream}}
			store, err := metrics.NewSQLiteStore(&metrics.SQLiteStoreConfig{DBPath: t.TempDir() + "/health.db"})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			mm := metrics.NewMetricsManager()
			sch := scheduler.NewChannelScheduler(nil, mm, metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), nil, nil)
			manager := healthcheck.NewManager(func() config.Config { return cfg }, store, nil,
				newHealthCheckFailureRecorder(sch, func() config.Config { return cfg }),
				healthcheck.Options{ScanInterval: time.Hour})
			manager.RegisterL1Fetcher("messages", func(_ context.Context, _ healthcheck.L1Request) (healthcheck.L1Response, error) {
				if level == "l1" {
					return healthcheck.L1Response{StatusCode: http.StatusServiceUnavailable, Body: []byte(`{"error":"unavailable"}`)}, nil
				}
				return healthcheck.L1Response{StatusCode: http.StatusOK, Body: []byte(`{"data":[{"id":"probe-model"}]}`)}, nil
			})
			manager.Start()
			defer manager.Stop()
			kind := healthcheck.CheckKindL1
			if level == "l2" {
				kind = healthcheck.CheckKindL2
			}
			deadline := time.After(5 * time.Second)
			for {
				records, err := store.GetKeyHealthForChannel("messages", uid)
				if err != nil {
					t.Fatal(err)
				}
				found := false
				for _, rec := range records {
					if rec.KeyMask == utils.MaskAPIKey(key) && rec.CheckKind == kind {
						if rec.LastStatus != healthcheck.StatusError || rec.ConsecutiveFailures != 1 {
							t.Fatalf("%s observation = %+v", kind, rec)
						}
						found = true
					}
				}
				if found {
					break
				}
				select {
				case <-deadline:
					t.Fatalf("%s observation missing: %+v", kind, records)
				case <-time.After(10 * time.Millisecond):
				}
			}
			if state := mm.GetKeyMetrics(server.URL, key, "claude"); state != nil && state.FailureCount != 0 {
				t.Fatalf("%s changed Key breaker metrics: %+v", kind, state)
			}
			if len(sch.GetChannelLogStore(scheduler.ChannelKindMessages).Get(metrics.GenerateMetricsIdentityKey(server.URL, key, "claude"))) != 1 {
				t.Fatalf("%s failure source log missing", kind)
			}
		})
	}
}
