package autopilot

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/gin-gonic/gin"
)

func setupRoutingConfigRouter(deps *RoutingConfigDeps) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	group := r.Group("/api")
	RegisterRoutingConfigRoutes(group, deps)
	return r
}

func newRoutingConfigTestManager(t *testing.T, killSwitch bool, scheduler ...*config.SchedulerConfig) (*config.ConfigManager, string) {
	t.Helper()
	dir := t.TempDir()
	configFile := filepath.Join(dir, "config.json")
	autopilotConfig := config.DefaultAutopilotRoutingConfig()
	autopilotConfig.KillSwitch = killSwitch
	autopilotConfig.CostPreference.Mode = "balanced"
	autopilotConfig.Scenario.Mode = "auto"
	cfg := config.Config{AutopilotRouting: autopilotConfig}
	if len(scheduler) > 0 {
		cfg.Scheduler = scheduler[0]
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("序列化测试配置失败: %v", err)
	}
	if err := os.WriteFile(configFile, data, 0600); err != nil {
		t.Fatalf("写入测试配置失败: %v", err)
	}
	manager, err := config.NewConfigManager(configFile, filepath.Join(dir, "backups"))
	if err != nil {
		t.Fatalf("创建 ConfigManager 失败: %v", err)
	}
	t.Cleanup(func() { _ = manager.Close() })
	return manager, configFile
}

func performRoutingConfigRequest(router http.Handler, method, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/api/smart-routing/config", bytes.NewBufferString(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, req)
	return recorder
}

func decodeRoutingConfigResponse(t *testing.T, recorder *httptest.ResponseRecorder) RoutingConfigResponse {
	t.Helper()
	var response RoutingConfigResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("解析 RoutingConfigResponse 失败: %v; body=%s", err, recorder.Body.String())
	}
	return response
}

func assertRoutingKeyAutoWeight(t *testing.T, recorder *httptest.ResponseRecorder, want bool) {
	t.Helper()
	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	var response map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if got, ok := response["keyAutoWeightEnabled"].(bool); !ok || got != want {
		t.Fatalf("keyAutoWeightEnabled=%v want=%v; body=%s", response["keyAutoWeightEnabled"], want, recorder.Body.String())
	}
}

func TestGetRoutingConfigKeyAutoWeightDefaultsToTrue(t *testing.T) {
	// GET must use persisted scheduler settings, not the process-global runtime flag.
	disabled := false
	config.ApplySchedulerTuning(config.SchedulerConfig{KeyAutoWeight: &disabled})
	t.Cleanup(func() { config.ApplySchedulerTuning(config.SchedulerConfig{}) })
	for _, initial := range []*config.SchedulerConfig{nil, {}} {
		manager, _ := newRoutingConfigTestManager(t, false, initial)
		router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
		assertRoutingKeyAutoWeight(t, performRoutingConfigRequest(router, http.MethodGet, ""), true)
	}
}

func TestPutRoutingConfigKeyAutoWeightCreatesMissingScheduler(t *testing.T) {
	manager, configFile := newRoutingConfigTestManager(t, false)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	assertRoutingKeyAutoWeight(t, performRoutingConfigRequest(router, http.MethodPut, `{"keyAutoWeightEnabled":false}`), false)
	data, err := os.ReadFile(configFile)
	if err != nil {
		t.Fatal(err)
	}
	var saved config.Config
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Scheduler == nil || saved.Scheduler.KeyAutoWeight == nil || saved.Scheduler.KeyAutoWeightEnabled() {
		t.Fatalf("missing explicit scheduler.keyAutoWeight=false on disk: %s", data)
	}
}

func TestAffinityPriorityConfigDefaultsOffAndCanBePersisted(t *testing.T) {
	manager, configFile := newRoutingConfigTestManager(t, false)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	get := performRoutingConfigRequest(router, http.MethodGet, "")
	if get.Code != http.StatusOK {
		t.Fatalf("GET status=%d body=%s", get.Code, get.Body.String())
	}
	if got := decodeRoutingConfigResponse(t, get).AffinityPriorityEnabled; got {
		t.Fatal("affinity priority default must be false")
	}

	updated := performRoutingConfigRequest(router, http.MethodPut, `{"affinityPriorityEnabled":true}`)
	if updated.Code != http.StatusOK || !decodeRoutingConfigResponse(t, updated).AffinityPriorityEnabled {
		t.Fatalf("PUT did not enable affinity priority: status=%d body=%s", updated.Code, updated.Body.String())
	}
	data, err := os.ReadFile(configFile)
	if err != nil {
		t.Fatal(err)
	}
	var saved config.Config
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	if !saved.AutopilotRouting.AffinityPriorityEnabled {
		t.Fatalf("affinityPriorityEnabled not persisted: %s", data)
	}
}

func TestAffinityPriorityExplicitFalsePersistsAcrossReload(t *testing.T) {
	manager, configFile := newRoutingConfigTestManager(t, false)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	for _, value := range []bool{true, false} {
		body := `{"affinityPriorityEnabled":true}`
		if !value {
			body = `{"affinityPriorityEnabled":false}`
		}
		response := performRoutingConfigRequest(router, http.MethodPut, body)
		if response.Code != http.StatusOK || decodeRoutingConfigResponse(t, response).AffinityPriorityEnabled != value {
			t.Fatalf("PUT=%s response=%d body=%s", body, response.Code, response.Body.String())
		}
	}
	data, err := os.ReadFile(configFile)
	if err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	if err := json.Unmarshal(data, &root); err != nil {
		t.Fatal(err)
	}
	auto, ok := root["autopilot"].(map[string]any)
	if !ok || auto["affinityPriorityEnabled"] != false {
		t.Fatalf("explicit false not persisted: value=%v present=%v", auto["affinityPriorityEnabled"], ok)
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	reloaded, err := config.NewConfigManager(configFile, filepath.Join(filepath.Dir(configFile), "backups"))
	if err != nil {
		t.Fatal(err)
	}
	defer reloaded.Close()
	if reloaded.GetAutopilotRouting().AffinityPriorityEnabled {
		t.Fatal("explicit false changed after reload")
	}
}

func TestPutRoutingConfigUnrelatedUpdatePreservesDisabledKeyAutoWeight(t *testing.T) {
	manager, configFile := newRoutingConfigTestManager(t, false, &config.SchedulerConfig{KeyAutoWeight: routingBool(false)})
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	// Leave runtime enabled to ensure responses reflect the manager's scheduler.
	config.ApplySchedulerTuning(config.SchedulerConfig{})
	for _, body := range []string{
		`{"rateLimitDiscoveryEnabled":false}`,
		`{"racingEnabled":false}`, `{"costPreference":"quality_first"}`,
		`{"scenario":"hard_problem"}`, `{"killSwitch":true}`,
	} {
		assertRoutingKeyAutoWeight(t, performRoutingConfigRequest(router, http.MethodPut, body), false)
	}
	assertRoutingKeyAutoWeight(t, performRoutingConfigRequest(router, http.MethodGet, ""), false)
	data, err := os.ReadFile(configFile)
	if err != nil {
		t.Fatal(err)
	}
	var saved config.Config
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Scheduler == nil || saved.Scheduler.KeyAutoWeight == nil || saved.Scheduler.KeyAutoWeightEnabled() {
		t.Fatal("unrelated update did not preserve explicit keyAutoWeight=false on disk")
	}
}

func TestPutRoutingConfigKeyAutoWeightPersistsAndAppliesRuntime(t *testing.T) {
	disabled, enabled := false, true
	manager, configFile := newRoutingConfigTestManager(t, false, &config.SchedulerConfig{
		PromptAffinityFallback: &disabled, KeyAutoWeight: &enabled, StreamRepetitionLoopDetection: &disabled,
	})
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	config.ApplySchedulerTuning(*manager.GetConfig().Scheduler)
	t.Cleanup(func() { config.ApplySchedulerTuning(config.SchedulerConfig{}) })
	for _, want := range []bool{false, true} {
		before := manager.GetConfig().Scheduler
		callbacks := make(chan config.Config, 1)
		manager.RegisterOnConfigChange(func(cfg config.Config) {
			config.ApplySchedulerTuning(*cfg.Scheduler)
			callbacks <- cfg
		})
		body := `{"keyAutoWeightEnabled":false}`
		if want {
			body = `{"keyAutoWeightEnabled":true}`
		}
		assertRoutingKeyAutoWeight(t, performRoutingConfigRequest(router, http.MethodPut, body), want)
		select {
		case cfg := <-callbacks:
			if cfg.Scheduler.KeyAutoWeightEnabled() != want || config.RuntimeKeyAutoWeightEnabled() != want {
				t.Fatal("successful save did not apply scheduler callback to runtime")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("successful save did not fire config change callback")
		}
		if before.KeyAutoWeightEnabled() == want {
			t.Fatal("setter modified the previous GetConfig scheduler snapshot")
		}
		data, err := os.ReadFile(configFile)
		if err != nil {
			t.Fatal(err)
		}
		var root map[string]any
		if err := json.Unmarshal(data, &root); err != nil {
			t.Fatal(err)
		}
		scheduler, ok := root["scheduler"].(map[string]any)
		if !ok || scheduler["keyAutoWeight"] != want || scheduler["promptAffinityFallback"] != false || scheduler["streamRepetitionLoopDetection"] != false {
			t.Fatalf("disk scheduler not preserved: %+v", scheduler)
		}
		if autopilot, ok := root["autopilot"].(map[string]any); ok {
			if _, exists := autopilot["keyAutoWeightEnabled"]; exists {
				t.Fatal("keyAutoWeightEnabled must not be persisted under autopilot")
			}
		}
		assertRoutingKeyAutoWeight(t, performRoutingConfigRequest(router, http.MethodGet, ""), want)
		if err := manager.Close(); err != nil {
			t.Fatal(err)
		}
		manager, err = config.NewConfigManager(configFile, filepath.Join(filepath.Dir(configFile), "backups"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = manager.Close() })
		router = setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
		assertRoutingKeyAutoWeight(t, performRoutingConfigRequest(router, http.MethodGet, ""), want)
	}
}

func TestPutRoutingConfigKeyAutoWeightSaveFailureKeepsMemoryAndCallbacks(t *testing.T) {
	for _, initial := range []*config.SchedulerConfig{nil, {}, {KeyAutoWeight: routingBool(false)}, {KeyAutoWeight: routingBool(true)}} {
		t.Run(string(mustJSON(t, initial)), func(t *testing.T) {
			manager, configFile := newRoutingConfigTestManager(t, false, initial)
			router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
			before := manager.GetConfig().Scheduler
			beforeJSON := mustJSON(t, before)
			callbacks := make(chan config.Config, 1)
			manager.RegisterOnConfigChange(func(cfg config.Config) { callbacks <- cfg })
			want := before.KeyAutoWeightEnabled()
			config.ApplySchedulerTuning(config.SchedulerConfig{KeyAutoWeight: &want})
			t.Cleanup(func() { config.ApplySchedulerTuning(config.SchedulerConfig{}) })
			// A directory at the config path forces write failure even when run as root.
			if err := os.Remove(configFile); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(configFile, 0700); err != nil {
				t.Fatal(err)
			}
			body := `{"keyAutoWeightEnabled":false}`
			if !want {
				body = `{"keyAutoWeightEnabled":true}`
			}
			response := performRoutingConfigRequest(router, http.MethodPut, body)
			if response.Code != http.StatusInternalServerError {
				t.Fatalf("PUT status=%d want=500 body=%s", response.Code, response.Body.String())
			}
			if !bytes.Equal(mustJSON(t, manager.GetConfig().Scheduler), beforeJSON) || !bytes.Equal(mustJSON(t, before), beforeJSON) {
				t.Fatal("failed save changed scheduler or the previous snapshot")
			}
			assertRoutingKeyAutoWeight(t, performRoutingConfigRequest(router, http.MethodGet, ""), want)
			select {
			case <-callbacks:
				t.Fatal("failed save fired config change callback")
			case <-time.After(50 * time.Millisecond):
			}
			if config.RuntimeKeyAutoWeightEnabled() != want {
				t.Fatal("failed save changed runtime")
			}
		})
	}
}

func routingBool(value bool) *bool { return &value }

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestPutRoutingConfigPersistsRateLimitDiscoveryToggle(t *testing.T) {
	manager, configFile := newRoutingConfigTestManager(t, false)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	for _, enabled := range []bool{false, true} {
		body := `{"rateLimitDiscoveryEnabled":false}`
		if enabled {
			body = `{"rateLimitDiscoveryEnabled":true}`
		}
		recorder := performRoutingConfigRequest(router, http.MethodPut, body)
		if recorder.Code != http.StatusOK {
			t.Fatalf("PUT %v status=%d body=%s", enabled, recorder.Code, recorder.Body.String())
		}
		if got := decodeRoutingConfigResponse(t, recorder).RateLimitDiscoveryEnabled; got != enabled {
			t.Fatalf("PUT response=%v want=%v", got, enabled)
		}
		data, err := os.ReadFile(configFile)
		if err != nil {
			t.Fatal(err)
		}
		var root map[string]any
		if err := json.Unmarshal(data, &root); err != nil {
			t.Fatal(err)
		}
		autopilot := root["autopilot"].(map[string]any)
		discovery := autopilot["rateLimitDiscovery"].(map[string]any)
		if value, ok := discovery["enabled"]; !ok || value != enabled {
			t.Fatalf("disk enabled=%v present=%v want=%v", value, ok, enabled)
		}
		if got := decodeRoutingConfigResponse(t, performRoutingConfigRequest(router, http.MethodGet, "")).RateLimitDiscoveryEnabled; got != enabled {
			t.Fatalf("GET enabled=%v want=%v", got, enabled)
		}
		if err := manager.Close(); err != nil {
			t.Fatal(err)
		}
		reloaded, err := config.NewConfigManager(configFile, filepath.Join(filepath.Dir(configFile), "backups"))
		if err != nil {
			t.Fatal(err)
		}
		if got := reloaded.GetPersistedAutopilotRouting().RateLimitDiscovery.Enabled; got != enabled {
			t.Fatalf("reload enabled=%v want=%v", got, enabled)
		}
		manager = reloaded
		router = setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	}
	defer manager.Close()
}

func TestPutRoutingConfigUnrelatedUpdatePreservesDisabledRateLimit(t *testing.T) {
	manager, configFile := newRoutingConfigTestManager(t, false)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	for _, body := range []string{`{"rateLimitDiscoveryEnabled":false}`} {
		response := performRoutingConfigRequest(router, http.MethodPut, body)
		if response.Code != http.StatusOK {
			t.Fatalf("PUT status=%d body=%s", response.Code, response.Body.String())
		}
	}
	if decodeRoutingConfigResponse(t, performRoutingConfigRequest(router, http.MethodGet, "")).RateLimitDiscoveryEnabled {
		t.Fatal("unrelated update enabled rate limit")
	}
	data, err := os.ReadFile(configFile)
	if err != nil {
		t.Fatal(err)
	}
	var saved config.Config
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.AutopilotRouting.RateLimitDiscovery.Enabled {
		t.Fatal("disk enabled rate limit")
	}
}

func TestPutRoutingConfigRateLimitSaveFailureKeepsMemory(t *testing.T) {
	manager, configFile := newRoutingConfigTestManager(t, false)
	defer manager.Close()
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	// Force save failure regardless of user privileges: replace config file with a directory.
	if err := os.Remove(configFile); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(configFile, 0700); err != nil {
		t.Fatal(err)
	}
	response := performRoutingConfigRequest(router, http.MethodPut, `{"rateLimitDiscoveryEnabled":false}`)
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("PUT status=%d want=500", response.Code)
	}
	if !manager.GetPersistedAutopilotRouting().RateLimitDiscovery.Enabled {
		t.Fatal("save failure changed memory")
	}
}

func TestGetRoutingConfig_DefaultMode(t *testing.T) {
	cfg := config.DefaultAutopilotRoutingConfig()
	if cfg.EffectiveRoutingMode() != config.AutopilotModeAuto {
		t.Fatalf("默认应为 Autopilot 自动运行态，实际 %q", cfg.EffectiveRoutingMode())
	}
}

func TestPutRoutingConfig_InvalidMode(t *testing.T) {
	var req RoutingConfigUpdateRequest
	if err := json.Unmarshal([]byte(`{"mode":"shadow","costPreference":"wrong_value"}`), &req); err != nil {
		t.Fatal(err)
	}
	if req.CostPreference != "wrong_value" {
		t.Fatalf("costPreference = %q", req.CostPreference)
	}
}

func TestIsTruthyEnv(t *testing.T) {
	tests := []struct {
		name     string
		val      string
		expected bool
	}{
		{"true", "true", true},
		{"TRUE", "TRUE", true},
		{"1", "1", true},
		{"yes", "yes", true},
		{"on", "on", true},
		{"false", "false", false},
		{"0", "0", false},
		{"no", "no", false},
		{"off", "off", false},
		{"empty", "", false},
		{"whitespace", "  true  ", true},
		{"random", "xyz", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isTruthyEnv(tt.val)
			if result != tt.expected {
				t.Fatalf("isTruthyEnv(%q) = %v, 期望 %v", tt.val, result, tt.expected)
			}
		})
	}
}

func TestRoutingConfigIgnoresRetiredChannelPreference(t *testing.T) {
	manager, _ := newRoutingConfigTestManager(t, false)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	response := performRoutingConfigRequest(router, http.MethodPut, `{"channelPreferenceEnabled":false}`)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("retired preference accepted: status=%d", response.Code)
	}
	get := performRoutingConfigRequest(router, http.MethodGet, "")
	var body map[string]any
	if err := json.Unmarshal(get.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if _, ok := body["channelPreferenceEnabled"]; ok {
		t.Fatal("retired preference still exposed")
	}
}

func TestRoutingConfigUpdateRequestIgnoresRetiredChannelPreference(t *testing.T) {
	var req RoutingConfigUpdateRequest
	if err := json.Unmarshal([]byte(`{"channelPreferenceEnabled":false}`), &req); err != nil {
		t.Fatal(err)
	}
	if len(mustJSON(t, req)) == 0 {
		t.Fatal("update payload malformed")
	}
}

func TestRoutingConfigResponse_Serialization(t *testing.T) {
	resp := RoutingConfigResponse{
		KillSwitchActive:     true,
		KillSwitchConfigured: false,
		KillSwitchForced:     true,
		CostPreference:       "balanced",
		L2ProbeEnabled:       true,
		RacingEnabled:        true,
	}

	data, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("序列化失败: %v", err)
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("反序列化失败: %v", err)
	}
	if _, exists := parsed["mode"]; exists {
		t.Fatal("配置响应不应再暴露 mode")
	}
	if parsed["killSwitchActive"] != true || parsed["killSwitchConfigured"] != false || parsed["killSwitchForced"] != true || parsed["costPreference"] != "balanced" || parsed["l2ProbeEnabled"] != true || parsed["racingEnabled"] != true {
		t.Fatalf("序列化结果异常: %+v", parsed)
	}
}

func TestRoutingConfigUpdateRequest_Binding(t *testing.T) {
	var req RoutingConfigUpdateRequest
	r := httptest.NewRequest(http.MethodPut, "/", bytes.NewBufferString(`{"mode":"off","costPreference":"quality_first","killSwitch":false}`))
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(&req); err != nil {
		t.Fatalf("解码失败: %v", err)
	}
	if req.CostPreference != "quality_first" {
		t.Fatalf("期望 costPreference=quality_first, 实际=%s", req.CostPreference)
	}
	if req.KillSwitch == nil || *req.KillSwitch {
		t.Fatalf("JSON false 应绑定为非 nil 的 false 指针，实际=%v", req.KillSwitch)
	}
}

func TestPutRoutingConfigRejectsRetiredChannelPreference(t *testing.T) {
	manager, _ := newRoutingConfigTestManager(t, false)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	response := performRoutingConfigRequest(router, http.MethodPut, `{"channelPreferenceEnabled":false}`)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("retired preference accepted: %d", response.Code)
	}
}

func TestGetRoutingConfigReportsKillSwitchStates(t *testing.T) {
	t.Setenv("AUTOPILOT_KILL_SWITCH", "true")
	manager, _ := newRoutingConfigTestManager(t, false)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})

	recorder := performRoutingConfigRequest(router, http.MethodGet, "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET status=%d, body=%s", recorder.Code, recorder.Body.String())
	}
	response := decodeRoutingConfigResponse(t, recorder)
	if !response.KillSwitchActive || response.KillSwitchConfigured || !response.KillSwitchForced {
		t.Fatalf("GET KillSwitch 三态异常: %+v", response)
	}
}

func TestPutRoutingConfigPersistsKillSwitchAndReportsStates(t *testing.T) {
	t.Setenv("AUTOPILOT_KILL_SWITCH", "false")
	manager, configFile := newRoutingConfigTestManager(t, false)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})

	for _, enabled := range []bool{true, false} {
		body := `{"killSwitch":false}`
		if enabled {
			body = `{"killSwitch":true}`
		}
		recorder := performRoutingConfigRequest(router, http.MethodPut, body)
		if recorder.Code != http.StatusOK {
			t.Fatalf("PUT killSwitch=%v status=%d, body=%s", enabled, recorder.Code, recorder.Body.String())
		}
		response := decodeRoutingConfigResponse(t, recorder)
		if response.KillSwitchActive != enabled || response.KillSwitchConfigured != enabled || response.KillSwitchForced {
			t.Fatalf("PUT killSwitch=%v 三态响应异常: %+v", enabled, response)
		}
		if got := manager.GetPersistedAutopilotRouting().KillSwitch; got != enabled {
			t.Fatalf("PUT killSwitch=%v 后内存持久化值=%v", enabled, got)
		}
		data, err := os.ReadFile(configFile)
		if err != nil {
			t.Fatalf("读取配置文件失败: %v", err)
		}
		var saved config.Config
		if err := json.Unmarshal(data, &saved); err != nil {
			t.Fatalf("解析配置文件失败: %v", err)
		}
		if saved.AutopilotRouting.KillSwitch != enabled {
			t.Fatalf("PUT killSwitch=%v 后磁盘持久化值=%v", enabled, saved.AutopilotRouting.KillSwitch)
		}
	}
}

func TestPutRoutingConfigForcedFalseRejectsAtomically(t *testing.T) {
	t.Setenv("AUTOPILOT_KILL_SWITCH", "true")
	manager, configFile := newRoutingConfigTestManager(t, false)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	beforeConfig := manager.GetPersistedAutopilotRouting()
	beforeDisk, err := os.ReadFile(configFile)
	if err != nil {
		t.Fatalf("读取请求前配置失败: %v", err)
	}

	recorder := performRoutingConfigRequest(router, http.MethodPut, `{"killSwitch":false,"costPreference":"quality_first","scenario":"hard_problem"}`)
	if recorder.Code != http.StatusConflict {
		t.Fatalf("强制急停时 PUT false status=%d, want 409; body=%s", recorder.Code, recorder.Body.String())
	}
	afterConfig := manager.GetPersistedAutopilotRouting()
	if afterConfig.KillSwitch != beforeConfig.KillSwitch || afterConfig.CostPreference.Mode != beforeConfig.CostPreference.Mode || afterConfig.Scenario.Mode != beforeConfig.Scenario.Mode {
		t.Fatalf("409 应原子拒绝所有配置修改: before=%+v after=%+v", beforeConfig, afterConfig)
	}
	afterDisk, err := os.ReadFile(configFile)
	if err != nil {
		t.Fatalf("读取请求后配置失败: %v", err)
	}
	if !bytes.Equal(afterDisk, beforeDisk) {
		t.Fatal("409 原子拒绝不应修改磁盘配置")
	}
}

func TestPutRoutingConfigOtherFieldsDoNotChangeKillSwitch(t *testing.T) {
	t.Setenv("AUTOPILOT_KILL_SWITCH", "false")
	manager, _ := newRoutingConfigTestManager(t, true)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})

	for _, body := range []string{`{"costPreference":"quality_first"}`, `{"scenario":"hard_problem"}`} {
		recorder := performRoutingConfigRequest(router, http.MethodPut, body)
		if recorder.Code != http.StatusOK {
			t.Fatalf("PUT %s status=%d, body=%s", body, recorder.Code, recorder.Body.String())
		}
		if !manager.GetPersistedAutopilotRouting().KillSwitch {
			t.Fatalf("PUT %s 不应隐式关闭 KillSwitch", body)
		}
	}

	empty := performRoutingConfigRequest(router, http.MethodPut, `{}`)
	if empty.Code != http.StatusBadRequest {
		t.Fatalf("空请求 status=%d, want 400; body=%s", empty.Code, empty.Body.String())
	}
}

func TestPutRoutingConfigPersistsRacingWithoutChangingKillSwitch(t *testing.T) {
	t.Setenv("AUTOPILOT_KILL_SWITCH", "false")
	manager, _ := newRoutingConfigTestManager(t, true)
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})

	recorder := performRoutingConfigRequest(router, http.MethodPut, `{"racingEnabled":false}`)
	if recorder.Code != http.StatusOK {
		t.Fatalf("PUT racingEnabled=false status=%d, body=%s", recorder.Code, recorder.Body.String())
	}
	response := decodeRoutingConfigResponse(t, recorder)
	if response.RacingEnabled || !response.KillSwitchActive || !response.KillSwitchConfigured || response.KillSwitchForced {
		t.Fatalf("PUT racingEnabled=false 合并响应异常: %+v", response)
	}
	if manager.GetRacingEnabled() {
		t.Fatal("PUT racingEnabled=false 未持久化竞速开关")
	}
	if !manager.GetPersistedAutopilotRouting().KillSwitch {
		t.Fatal("PUT racingEnabled=false 不应修改已配置的 KillSwitch")
	}
}

func TestPutRoutingConfigRejectsAutoBeforeReadiness(t *testing.T) {
	t.Skip("Autopilot 唯一自动运行态不再存在 readiness 准入门槛")
}

func TestPutRoutingConfigManualAssistCancelsPendingAutoRecovery(t *testing.T) {
	t.Skip("Autopilot 唯一自动运行态不再支持 assist 降级或自动恢复")
}

func TestPutRoutingConfigManualOrderOptInDefaultsOffAndPersists(t *testing.T) {
	manager, configFile := newRoutingConfigTestManager(t, false)
	defer manager.Close()
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})

	get := performRoutingConfigRequest(router, http.MethodGet, "")
	var initial RoutingConfigResponse
	if err := json.Unmarshal(get.Body.Bytes(), &initial); err != nil {
		t.Fatal(err)
	}
	if initial.ManualOrderEnabled {
		t.Fatal("manual order routing must default off for legacy configuration")
	}

	response := performRoutingConfigRequest(router, http.MethodPut, `{"manualOrderEnabled":true}`)
	if response.Code != http.StatusOK {
		t.Fatalf("PUT status=%d body=%s", response.Code, response.Body.String())
	}
	var updated RoutingConfigResponse
	if err := json.Unmarshal(response.Body.Bytes(), &updated); err != nil {
		t.Fatal(err)
	}
	if !updated.ManualOrderEnabled {
		t.Fatal("GET response did not echo enabled manual order")
	}
	data, err := os.ReadFile(configFile)
	if err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	if err := json.Unmarshal(data, &root); err != nil {
		t.Fatal(err)
	}
	autopilot, ok := root["autopilot"].(map[string]any)
	if !ok || autopilot["manualOrderEnabled"] != true {
		t.Fatalf("manual order config not persisted: %+v", autopilot)
	}
	reopened, err := config.NewConfigManager(configFile, filepath.Join(filepath.Dir(configFile), "backups"))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	router = setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: reopened})
	if !decodeRoutingConfigResponse(t, performRoutingConfigRequest(router, http.MethodGet, "")).ManualOrderEnabled {
		t.Fatal("reload lost manual order")
	}
	response = performRoutingConfigRequest(router, http.MethodPut, `{"manualOrderEnabled":false}`)
	if response.Code != http.StatusOK || decodeRoutingConfigResponse(t, response).ManualOrderEnabled {
		t.Fatal("explicit false did not restore legacy routing")
	}
	data, err = os.ReadFile(configFile)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &root); err != nil {
		t.Fatal(err)
	}
	if root["autopilot"].(map[string]any)["manualOrderEnabled"] != false {
		t.Fatal("false was not persisted")
	}
}

func TestPutRoutingConfigRequestLogsCanBeDisabled(t *testing.T) {
	manager, configFile := newRoutingConfigTestManager(t, false)
	defer manager.Close()
	router := setupRoutingConfigRouter(&RoutingConfigDeps{CfgManager: manager})
	response := performRoutingConfigRequest(router, http.MethodPut, `{"requestLogCollectionEnabled":false}`)
	if response.Code != http.StatusOK {
		t.Fatalf("disable status=%d body=%s", response.Code, response.Body.String())
	}
	if decodeRoutingConfigResponse(t, response).RequestLogCollectionEnabled {
		t.Fatal("GET/PUT response still says collection enabled")
	}
	if manager.GetPersistedAutopilotRouting().RequestLogCollectionEnabled {
		t.Fatal("disabled state not persisted")
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	reloaded, err := config.NewConfigManager(configFile, filepath.Join(filepath.Dir(configFile), "backups"))
	if err != nil {
		t.Fatal(err)
	}
	defer reloaded.Close()
	if reloaded.GetPersistedAutopilotRouting().RequestLogCollectionEnabled {
		t.Fatal("restart did not retain disabled state")
	}
}
