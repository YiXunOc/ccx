package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRoutingModeWeightFollowsEnvironmentAndHotSwitch(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	data, err := json.Marshal(Config{Scheduler: &SchedulerConfig{}, AutopilotRouting: DefaultAutopilotRoutingConfig()})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AUTOPILOT_KILL_SWITCH", "true")
	cm, err := NewConfigManager(path, "")
	if err != nil {
		t.Fatal(err)
	}
	defer cm.Close()
	defer ApplySchedulerTuning(SchedulerConfig{})
	apply := func(cfg Config) {
		tuning := SchedulerConfig{}
		if cfg.Scheduler != nil {
			tuning = *cfg.Scheduler
		}
		ApplySchedulerTuningForRouting(tuning, !cfg.AutopilotRouting.KillSwitch)
	}
	apply(cm.GetConfig())
	if RuntimeKeyAutoWeightEnabled() {
		t.Fatal("environment kill switch did not disable key weight")
	}
	// Environment override is removed; subsequent config updates must restore saved setting.
	os.Unsetenv("AUTOPILOT_KILL_SWITCH")
	applied := make(chan struct{}, 4)
	cm.RegisterOnConfigChange(func(cfg Config) { apply(cfg); applied <- struct{}{} })
	for _, off := range []bool{true, false} {
		if err := cm.SetAutopilotKillSwitch(off); err != nil {
			t.Fatal(err)
		}
		select {
		case <-applied:
		case <-time.After(2 * time.Second):
			t.Fatal("routing mode callback missing")
		}
		if got := RuntimeKeyAutoWeightEnabled(); got == off {
			t.Fatalf("kill switch=%v, effective key weight=%v", off, got)
		}
	}
}

func TestRuntimeKeyAutoWeightFollowsRoutingMode(t *testing.T) {
	defer ApplySchedulerTuning(SchedulerConfig{})
	ApplySchedulerTuningForRouting(SchedulerConfig{}, false)
	if RuntimeKeyAutoWeightEnabled() {
		t.Fatal("routing off must disable automatic key weighting")
	}
	ApplySchedulerTuningForRouting(SchedulerConfig{}, true)
	if !RuntimeKeyAutoWeightEnabled() {
		t.Fatal("routing on must restore configured automatic key weighting")
	}
	no := false
	ApplySchedulerTuningForRouting(SchedulerConfig{KeyAutoWeight: &no}, true)
	if RuntimeKeyAutoWeightEnabled() {
		t.Fatal("explicit keyAutoWeight=false must still be honored")
	}
}
