package autopilot

import (
	"slices"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
)

func TestManualOrderRankFusion(t *testing.T) {
	items := []ManualOrderItem{{10, .1, true, "m"}, {50, .9, true, "m"}, {100, .8, true, "m"}}
	for _, tcase := range []struct {
		name string
		mode CostPreferenceMode
		want []int
	}{
		{"cost", CostPrefCostFirst, []int{0, 1, 2}}, {"reverse", CostPrefQualityFirst, []int{2, 1, 0}}, {"balanced", CostPrefBalanced, []int{1, 0, 2}},
	} {
		t.Run(tcase.name, func(t *testing.T) {
			if got := ManualOrderIndices(tcase.mode, items); !slices.Equal(got, tcase.want) {
				t.Fatalf("rank=%v want=%v", got, tcase.want)
			}
		})
	}
	for _, pair := range [][]ManualOrderItem{items[:2], {{10, .1, false, "m"}, {50, .9, true, "m"}}, {{10, .1, true, "m"}, {50, .9, true, "other"}}} {
		if got := ManualOrderIndices(CostPrefBalanced, pair); !slices.Equal(got, []int{0, 1}) {
			t.Fatalf("tie or incomparable evidence reordered: %v", got)
		}
	}
}

func TestManualOrderPreferenceReusesExistingPrecedence(t *testing.T) {
	on := true
	cfg := config.AutopilotRoutingConfig{ManualOrderEnabled: &on, CostPreference: config.CostPreferenceConfig{Mode: "cost_first", PerTaskClass: map[string]string{string(TaskClassWorker): "quality_first"}}}
	req := RequestProfile{TaskClass: TaskClassWorker}
	if got := ManualOrderPreference(cfg, &req); got != CostPrefQualityFirst {
		t.Fatal(got)
	}
	req.ScenarioPreset = &ScenarioPreset{CostPreference: "balanced"}
	if got := ManualOrderPreference(cfg, &req); got != CostPrefBalanced {
		t.Fatal(got)
	}
	req.CostPreferenceOverride = "cost_first"
	if got := ManualOrderPreference(cfg, &req); got != CostPrefCostFirst {
		t.Fatal(got)
	}
	cfg.KillSwitch = true
	if got := ManualOrderPreference(cfg, &req); got != "" {
		t.Fatal(got)
	}
	cfg.KillSwitch = false
	cfg.ManualOrderEnabled = nil
	if got := ManualOrderPreference(cfg, &req); got != "" {
		t.Fatal(got)
	}
}
