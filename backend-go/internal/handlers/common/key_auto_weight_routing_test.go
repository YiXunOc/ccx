package common

import (
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

func TestRoutingModeControlsActualKeyWeightOrder(t *testing.T) {
	defer config.ApplySchedulerTuning(config.SchedulerConfig{})
	mm := metrics.NewMetricsManager()
	defer mm.Stop()
	upstream := &config.UpstreamConfig{ChannelUID: "ch-weight", APIKeys: []string{"sk-unhealthy", "sk-healthy"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "sk-unhealthy", Weight: 2}, {Key: "sk-healthy", Weight: 1}}}
	for i := 0; i < 10; i++ {
		mm.KeyAutoWeight().RecordFailure(upstream.ChannelUID, metrics.ModelCircuitKeyHash("sk-unhealthy"), time.Now())
	}
	pick := func() string {
		factor := keyAutoWeightFactor(mm)
		_, key, err := selectAttemptAPIKey(nil, scheduler.ChannelKindMessages, 0, upstream, nil, nil, "model", nil, nil, factor)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	config.ApplySchedulerTuningForRouting(config.SchedulerConfig{}, false)
	if key := pick(); key != "sk-unhealthy" {
		t.Fatalf("off mode must preserve configured key weight; got %s", key)
	}
	config.ApplySchedulerTuningForRouting(config.SchedulerConfig{}, true)
	if key := pick(); key != "sk-healthy" {
		t.Fatalf("on mode must honor automatic key weight; got %s", key)
	}
}
