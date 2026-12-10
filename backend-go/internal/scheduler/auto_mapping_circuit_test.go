package scheduler

import (
	"context"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
)

func TestAutoManagedChannelCircuitDoesNotPreemptPerKeyPhysicalMapping(t *testing.T) {
	cfg := config.Config{Upstream: []config.UpstreamConfig{
		{Name: "mapped", ChannelUID: "mapped", BaseURL: "https://mapped.example.com", APIKeys: []string{"sk-mapped"}, Status: "active", Priority: 1, AutoManaged: true},
		{Name: "backup", ChannelUID: "backup", BaseURL: "https://backup.example.com", APIKeys: []string{"sk-backup"}, Status: "active", Priority: 2},
	}}
	sched, cleanup := createTestScheduler(t, cfg)
	defer cleanup()
	sched.SetModelSupportResolverProvider(func(_ context.Context, _ ChannelKind, _ *config.UpstreamConfig, model string) (bool, string, string, string) {
		return true, model, "", ""
	})
	tracker := sched.messagesMetricsManager.ModelCircuit()
	hash := metrics.ModelCircuitKeyHash("sk-mapped")
	tracker.RecordModelFailure("mapped", hash, "alias", "old alias fault")
	tracker.RecordModelFailure("mapped", hash, "alias", "old alias fault")
	result, err := sched.SelectChannel(context.Background(), "", map[int]bool{}, ChannelKindMessages, "alias", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if result.ChannelIndex != 0 {
		t.Fatalf("mapped channel rejected on alias despite per-key physical target; selected %d", result.ChannelIndex)
	}
}
