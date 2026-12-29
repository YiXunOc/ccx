package scheduler

import (
	"fmt"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
)

func TestDeleteChannelLogsDoesNotRestoreEvictedSharedAttempt(t *testing.T) {
	const url = "https://shared.example.com"
	const key = "fixture-shared-key"
	s, cleanup := createTestScheduler(t, config.Config{Upstream: []config.UpstreamConfig{{Name: "remaining", ChannelUID: "keep", BaseURL: url, APIKeys: []string{key}, ServiceType: "claude"}}})
	defer cleanup()
	store := s.GetChannelLogStore(ChannelKindMessages)
	bucket := metrics.GenerateMetricsIdentityKey(url, key, "claude")
	for _, id := range []string{"removed", "keep"} {
		store.Record(bucket, &metrics.ChannelLog{RequestID: id, ChannelUID: id, RequestCorrelationID: id, AttemptSeq: 1, Status: metrics.StatusPending})
	}
	for i := 0; i < 50; i++ {
		store.Record(bucket, &metrics.ChannelLog{RequestID: fmt.Sprint(i), ChannelUID: "keep", Status: metrics.StatusCompleted})
	}
	s.DeleteChannelLogs(&config.UpstreamConfig{Name: "removed", ChannelUID: "removed", BaseURL: url, APIKeys: []string{key}, ServiceType: "claude"}, ChannelKindMessages)
	for _, id := range []string{"removed", "keep"} {
		store.Complete(bucket, id, func(log *metrics.ChannelLog) { log.Status = metrics.StatusCompleted })
	}
	if rows := store.GetByCorrelation("removed"); len(rows) != 0 {
		t.Fatal("removed channel's attempt restored into shared bucket")
	}
	if rows := store.GetByCorrelation("keep"); len(rows) != 1 || rows[0].Status != metrics.StatusCompleted {
		t.Fatal("remaining channel's attempt was lost")
	}
}
