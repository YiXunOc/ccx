package autopilot

import (
	"net/http"
	"os"
	"strings"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/logger"
	"github.com/gin-gonic/gin"
)

// ─── 请求/响应类型 ────────────────────────────────────────────────────────────────────

// ScenarioPresetView 场景预设参数摘要（含配置覆盖后的生效值）。
type ScenarioPresetView struct {
	Key               string `json:"key"`
	MinQualityTier    string `json:"minQualityTier"`
	CostPreference    string `json:"costPreference"`
	EffortFloor       string `json:"effortFloor,omitempty"`
	EffortCeil        string `json:"effortCeil,omitempty"`
	QualityBenefitCap string `json:"qualityBenefitCap,omitempty"`
}

// RoutingConfigResponse GET /smart-routing/config 响应体。
// 安全视图，只暴露只读字段，不暴露完整配置。
type RoutingConfigResponse struct {
	RequestLogCollectionEnabled bool                 `json:"requestLogCollectionEnabled"`
	RequestLogCollectionActive  bool                 `json:"requestLogCollectionActive"`
	KillSwitchActive            bool                 `json:"killSwitchActive"`
	KillSwitchConfigured        bool                 `json:"killSwitchConfigured"`
	KillSwitchForced            bool                 `json:"killSwitchForced"`
	CostPreference              string               `json:"costPreference,omitempty"`
	ManualOrderEnabled          bool                 `json:"manualOrderEnabled"`
	Scenario                    string               `json:"scenario,omitempty"`
	ScenarioPresets             []ScenarioPresetView `json:"scenarioPresets,omitempty"`
	L2ProbeEnabled              bool                 `json:"l2ProbeEnabled,omitempty"`
	RacingEnabled               bool                 `json:"racingEnabled,omitempty"`
	AffinityPriorityEnabled     bool                 `json:"affinityPriorityEnabled"`
	RateLimitDiscoveryEnabled   bool                 `json:"rateLimitDiscoveryEnabled"`
	KeyAutoWeightEnabled        bool                 `json:"keyAutoWeightEnabled"`
}

// RoutingConfigUpdateRequest PUT /smart-routing/config 请求体。
// 仅允许修改下方显式列出的持久化配置字段。
type RoutingConfigUpdateRequest struct {
	RequestLogCollectionEnabled *bool  `json:"requestLogCollectionEnabled,omitempty"`
	KillSwitch                  *bool  `json:"killSwitch,omitempty"`
	RolloutPercent              *int   `json:"rolloutPercent,omitempty"`
	CostPreference              string `json:"costPreference,omitempty"`
	ManualOrderEnabled          *bool  `json:"manualOrderEnabled,omitempty"`
	Scenario                    string `json:"scenario,omitempty"`
	RacingEnabled               *bool  `json:"racingEnabled,omitempty"`
	AffinityPriorityEnabled     *bool  `json:"affinityPriorityEnabled,omitempty"`
	RateLimitDiscoveryEnabled   *bool  `json:"rateLimitDiscoveryEnabled,omitempty"`
	KeyAutoWeightEnabled        *bool  `json:"keyAutoWeightEnabled,omitempty"`
}

// ─── 路由注册 ─────────────────────────────────────────────────────────────────────────

// RoutingConfigDeps 智能路由配置路由的依赖注入。
type RoutingConfigDeps struct {
	CfgManager  *config.ConfigManager
	TraceStore  *TraceStore
	RequestLogs *logger.RequestLogCollection
}

// RegisterRoutingConfigRoutes 注册智能路由配置 API 路由。
// 路由挂载到 /api/smart-routing/config。
func RegisterRoutingConfigRoutes(group *gin.RouterGroup, deps *RoutingConfigDeps) {
	group.GET("/smart-routing/config", handleGetRoutingConfig(deps))
	group.PUT("/smart-routing/config", handleUpdateRoutingConfig(deps))
}

// ─── 处理函数 ─────────────────────────────────────────────────────────────────────────

// handleGetRoutingConfig GET /api/smart-routing/config
// 返回当前智能路由配置的安全视图。
func handleGetRoutingConfig(deps *RoutingConfigDeps) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.JSON(http.StatusOK, currentRoutingConfigResponse(deps))
	}
}

// handleUpdateRoutingConfig PUT /api/smart-routing/config
// 更新请求中明确提交的智能路由设置。
func handleUpdateRoutingConfig(deps *RoutingConfigDeps) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req RoutingConfigUpdateRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "无效的请求体"})
			return
		}

		if req.RequestLogCollectionEnabled != nil {
			// Keep logging changes separate so saving one field cannot partially apply others.
			if req.KillSwitch != nil || req.RolloutPercent != nil || req.ManualOrderEnabled != nil || req.CostPreference != "" || req.Scenario != "" || req.RacingEnabled != nil || req.AffinityPriorityEnabled != nil || req.RateLimitDiscoveryEnabled != nil || req.KeyAutoWeightEnabled != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": "请单独修改请求日志收集状态"})
				return
			}
			enabled := *req.RequestLogCollectionEnabled
			persist := func() error { return deps.CfgManager.SetRequestLogCollectionEnabled(enabled) }
			var err error
			if deps.RequestLogs != nil {
				err = deps.RequestLogs.SetEnabled(enabled, persist)
			} else if !enabled {
				err = persist()
			}
			if err != nil || (enabled && deps.RequestLogs == nil) {
				message := "无法关闭请求日志收集，请检查配置文件权限"
				if enabled {
					message = "无法启用请求日志收集，请检查日志目录和配置文件权限"
				}
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": message})
				return
			}
			c.JSON(http.StatusOK, currentRoutingConfigResponse(deps))
			return
		}

		killSwitchForced := isTruthyEnv(os.Getenv("AUTOPILOT_KILL_SWITCH"))
		if req.KillSwitch != nil && !*req.KillSwitch && killSwitchForced {
			c.JSON(http.StatusConflict, gin.H{"error": "AUTOPILOT_KILL_SWITCH 正在强制启用急停，无法通过 WebUI 关闭"})
			return
		}

		// 校验 costPreference
		if req.CostPreference != "" {
			validCP := map[string]bool{"quality_first": true, "balanced": true, "cost_first": true}
			if !validCP[strings.ToLower(req.CostPreference)] {
				c.JSON(http.StatusBadRequest, gin.H{"error": "无效的 costPreference，可选值: quality_first/balanced/cost_first"})
				return
			}
			if err := deps.CfgManager.SetCostPreferenceMode(req.CostPreference); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "保存价格偏向失败"})
				return
			}
		}

		// 校验 scenario（auto / daily_dev / hard_problem / background / batch_cheap）
		if req.Scenario != "" {
			if !isValidScenarioMode(req.Scenario) {
				c.JSON(http.StatusBadRequest, gin.H{"error": "无效的 scenario，可选值: " + strings.Join(config.ValidScenarioModes, "/")})
				return
			}
			if err := deps.CfgManager.SetScenarioMode(req.Scenario); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "保存场景预设失败"})
				return
			}
		}

		if req.ManualOrderEnabled != nil {
			if err := deps.CfgManager.SetManualOrderEnabled(*req.ManualOrderEnabled); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "保存按顺序路由配置失败"})
				return
			}
		}

		// 竞速模式全局开关（racing.enabled）
		if req.RacingEnabled != nil {
			if err := deps.CfgManager.SetRacingEnabled(*req.RacingEnabled); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "保存竞速配置失败"})
				return
			}
		}
		if req.AffinityPriorityEnabled != nil {
			if err := deps.CfgManager.SetAffinityPriorityEnabled(*req.AffinityPriorityEnabled); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "保存亲和优先配置失败"})
				return
			}
		}
		if req.RateLimitDiscoveryEnabled != nil {
			if err := deps.CfgManager.SetRateLimitDiscoveryEnabled(*req.RateLimitDiscoveryEnabled); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "保存自动限流配置失败"})
				return
			}
		}

		if req.KeyAutoWeightEnabled != nil {
			if err := deps.CfgManager.SetKeyAutoWeightEnabled(*req.KeyAutoWeightEnabled); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "保存自动权重配置失败"})
				return
			}
		}

		if req.KillSwitch == nil && req.ManualOrderEnabled == nil && req.CostPreference == "" && req.Scenario == "" && req.RacingEnabled == nil && req.AffinityPriorityEnabled == nil && req.RateLimitDiscoveryEnabled == nil && req.KeyAutoWeightEnabled == nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "至少需要提供一项可修改的智能路由配置"})
			return
		}

		if req.KillSwitch != nil {
			if err := deps.CfgManager.SetAutopilotKillSwitch(*req.KillSwitch); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "保存急停开关失败"})
				return
			}
		}

		// 返回更新后的安全视图
		c.JSON(http.StatusOK, currentRoutingConfigResponse(deps))
	}
}

// isValidScenarioMode 校验场景模式是否合法（大小写不敏感，规范化后比较）。
func isValidScenarioMode(mode string) bool {
	normalized := strings.ToLower(strings.TrimSpace(mode))
	for _, valid := range config.ValidScenarioModes {
		if normalized == valid {
			return true
		}
	}
	return false
}

func currentRoutingConfigResponse(deps *RoutingConfigDeps) RoutingConfigResponse {
	cfgManager := deps.CfgManager
	cfg := cfgManager.GetPersistedAutopilotRouting()
	configured := cfg.KillSwitch
	forced := isTruthyEnv(os.Getenv("AUTOPILOT_KILL_SWITCH"))
	response := routingConfigResponse(cfg, configured, forced, cfgManager.GetRacingEnabled())
	response.KeyAutoWeightEnabled = cfgManager.GetKeyAutoWeightEnabled()
	response.RequestLogCollectionEnabled = cfg.RequestLogCollectionEnabled
	response.RequestLogCollectionActive = deps.RequestLogs != nil && deps.RequestLogs.Sink() != nil
	return response
}

func routingConfigResponse(cfg config.AutopilotRoutingConfig, killSwitchConfigured, killSwitchForced, racingEnabled bool) RoutingConfigResponse {
	cfg.KillSwitch = killSwitchConfigured || killSwitchForced
	presets := BuiltinScenarioPresets(cfg.Scenario)
	views := make([]ScenarioPresetView, 0, len(presets))
	for _, key := range []string{"daily_dev", "hard_problem", "background", "batch_cheap"} {
		if p, ok := presets[key]; ok {
			view := ScenarioPresetView{
				Key:            p.Key,
				MinQualityTier: string(p.MinQualityTier),
				CostPreference: p.CostPreference,
				EffortFloor:    string(p.EffortFloor),
				EffortCeil:     string(p.EffortCeil),
			}
			if p.HasBenefitCap {
				view.QualityBenefitCap = string(p.QualityBenefitCap)
			}
			views = append(views, view)
		}
	}

	scenario := cfg.Scenario.Mode
	if scenario == "" {
		scenario = ScenarioModeAuto
	}
	return RoutingConfigResponse{
		KillSwitchActive:          cfg.KillSwitch,
		KillSwitchConfigured:      killSwitchConfigured,
		KillSwitchForced:          killSwitchForced,
		CostPreference:            cfg.CostPreference.Mode,
		ManualOrderEnabled:        cfg.ManualOrderEnabled != nil && *cfg.ManualOrderEnabled,
		Scenario:                  scenario,
		ScenarioPresets:           views,
		L2ProbeEnabled:            cfg.HealthCheck.L2ProbeEnabled,
		RacingEnabled:             racingEnabled,
		AffinityPriorityEnabled:   cfg.AffinityPriorityEnabled,
		RateLimitDiscoveryEnabled: cfg.RateLimitDiscovery.Enabled,
	}
}

// isTruthyEnv 判断环境变量值是否为真。
func isTruthyEnv(val string) bool {
	v := strings.ToLower(strings.TrimSpace(val))
	return v == "true" || v == "1" || v == "yes" || v == "on"
}
