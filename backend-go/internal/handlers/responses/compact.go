// Package responses 提供 Responses API 的处理器
package responses

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/errutil"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/keypool"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/middleware"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/BenedictKing/ccx/internal/utils"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/sjson"
)

// compactError 封装 compact 请求错误
type compactError struct {
	status         int
	body           []byte
	shouldFailover bool
	err            error
	notSent        bool // qualification denied or local build failed; do not account an outbound attempt
}

func (e *compactError) errorInfo() string {
	if e == nil {
		return ""
	}
	if len(e.body) > 0 {
		return strings.TrimSpace(string(e.body))
	}
	if e.err != nil {
		return e.err.Error()
	}
	if e.status != 0 {
		return http.StatusText(e.status)
	}
	return ""
}

// CompactHandler Responses API compact 端点处理器
// POST /v1/responses/compact - 压缩对话上下文，用于长期代理工作流
func CompactHandler(
	envCfg *config.EnvConfig,
	cfgManager *config.ConfigManager,
	sessionManager *session.SessionManager,
	channelScheduler *scheduler.ChannelScheduler,
) gin.HandlerFunc {
	return gin.HandlerFunc(func(c *gin.Context) {
		// 认证
		middleware.ProxyAuthMiddleware(envCfg)(c)
		if c.IsAborted() {
			return
		}
		common.EnsureRequestCorrelation(c)

		// 读取请求体
		maxBodySize := envCfg.MaxRequestBodySize
		bodyBytes, err := common.ReadRequestBody(c, maxBodySize)
		if err != nil {
			return
		}

		// 提取对话标识用于 Trace 亲和性
		userID := utils.ExtractUnifiedSessionID(c, bodyBytes)
		var compactReq types.ResponsesRequest
		if len(bodyBytes) > 0 {
			_ = json.Unmarshal(bodyBytes, &compactReq)
		}
		common.SetRequestLogContext(c, userID, countResponsesUserMessages(compactReq.Input))
		common.AttachAutopilotRequestProfile(c, scheduler.ChannelKindResponses, extractCompactRequestModel(bodyBytes), "summarize", userID, bodyBytes, 0)

		// 检查是否为多渠道模式
		isMultiChannel := channelScheduler.IsMultiChannelMode(scheduler.ChannelKindResponses)

		if isMultiChannel {
			handleMultiChannelCompact(c, envCfg, cfgManager, channelScheduler, sessionManager, bodyBytes, userID)
		} else {
			handleSingleChannelCompact(c, envCfg, cfgManager, channelScheduler, sessionManager, bodyBytes)
		}
	})
}

// handleSingleChannelCompact 单渠道 compact 请求（带 key 轮转）
func handleSingleChannelCompact(
	c *gin.Context,
	envCfg *config.EnvConfig,
	cfgManager *config.ConfigManager,
	channelScheduler *scheduler.ChannelScheduler,
	sessionManager *session.SessionManager,
	bodyBytes []byte,
) {
	upstream, channelIndex, err := cfgManager.GetCurrentResponsesUpstreamWithIndex()
	if err != nil {
		c.JSON(503, gin.H{"error": "未配置任何 Responses 渠道"})
		return
	}

	if len(upstream.APIKeys) == 0 {
		c.JSON(503, gin.H{"error": "当前渠道未配置 API 密钥"})
		return
	}

	route := scheduler.ChannelRouteRef{Kind: string(scheduler.ChannelKindResponses), Index: channelIndex, ChannelUID: upstream.ChannelUID}
	if handled, _ := tryCompactChannelWithAllKeys(c, upstream, route, extractCompactRequestModel(bodyBytes), cfgManager, channelScheduler, bodyBytes, envCfg, sessionManager); handled {
		return
	}

	// 所有 key 都失败
	c.JSON(503, gin.H{
		"type": "error",
		"error": gin.H{
			"type":    "service_unavailable",
			"message": "All upstream channels are currently unavailable",
		},
	})
}

// handleMultiChannelCompact 多渠道 compact 请求（带故障转移和亲和性）
func handleMultiChannelCompact(
	c *gin.Context,
	envCfg *config.EnvConfig,
	cfgManager *config.ConfigManager,
	channelScheduler *scheduler.ChannelScheduler,
	sessionManager *session.SessionManager,
	bodyBytes []byte,
	userID string,
) {
	failedRoutes := make(map[scheduler.ChannelRouteKey]bool)
	requestModel := extractCompactRequestModel(bodyBytes)
	maxAttempts := channelScheduler.GetFederatedCandidateCount(scheduler.ChannelKindResponses)
	for attempt := 0; attempt < maxAttempts; attempt++ {
		selectCtx := scheduler.WithCandidateRequestModels(c.Request.Context(), func(upstream *config.UpstreamConfig) []string {
			return compactCandidateSources(upstream, requestModel)
		})
		selection, err := channelScheduler.SelectChannelWithOptions(selectCtx, scheduler.SelectionOptions{
			UserID: userID, FailedRoutes: failedRoutes, Kind: scheduler.ChannelKindResponses,
			Model: requestModel, RoutePrefix: c.Param("routePrefix"), ChannelName: c.GetHeader("X-Channel"),
		})
		if err != nil {
			break
		}
		upstream, route := selection.Upstream, selection.Route
		handled, successKey := tryCompactChannelWithAllKeys(c, upstream, route, requestModel, cfgManager, channelScheduler, bodyBytes, envCfg, sessionManager)
		if handled {
			if successKey != "" {
				channelScheduler.SetTraceAffinityRouteForRequirement(userID, route, scheduler.ChannelKindResponses, nil)
				channelScheduler.TrackConversation(scheduler.ChannelKind(route.Kind), userID, requestModel, route.Index, upstream.Name, "", "", 0, "", common.AgentContextFromGin(c))
			}
			return
		}
		failedRoutes[route.Key()] = true
	}

	// 所有渠道都失败
	c.JSON(503, gin.H{
		"type": "error",
		"error": gin.H{
			"type":    "service_unavailable",
			"message": "All upstream channels are currently unavailable",
		},
	})
}

func compactModelSource(upstream *config.UpstreamConfig, original string, local bool) string {
	if local && upstream != nil && upstream.CompactModel != "" {
		return upstream.CompactModel
	}
	return original
}

func compactCandidateSources(upstream *config.UpstreamConfig, original string) []string {
	local := compactModelSource(upstream, original, true)
	if needsLocalCompact(upstream) || local == original {
		return []string{local}
	}
	return []string{original, local}
}

// compactModelTarget resolves one exact mapping from the chosen source.
func compactModelTarget(upstream *config.UpstreamConfig, original string, local bool) string {
	original = compactModelSource(upstream, original, local)
	if target := upstream.ManualModel(original); target != "" {
		return target
	}
	return original
}

// compactUpstreamForKey keeps request construction and endpoint accounting on
// the same physical endpoint without mutating the shared channel.
func compactUpstreamForKey(upstream *config.UpstreamConfig, key string) *config.UpstreamConfig {
	if bound := upstream.BoundBaseURLForKey(key); bound != "" {
		attempt := *upstream
		attempt.BaseURL = bound
		attempt.BaseURLs = []string{bound}
		return &attempt
	}
	return upstream
}

func compactKeyExclusions(upstream *config.UpstreamConfig, model string, source ...string) map[string]bool {
	excluded := make(map[string]bool, len(upstream.APIKeys))
	for _, key := range upstream.APIKeys {
		excluded[key] = true
	}
	for _, candidate := range keypool.CandidatesForModelWeighted(upstream, nil, model, nil, nil, source...) {
		delete(excluded, candidate.APIKey)
	}
	return excluded
}

type compactRoute struct {
	index                   int
	apiType, metricsService string
	manager                 *metrics.MetricsManager
	logs                    *metrics.ChannelLogStore
}

func newCompactRoute(s *scheduler.ChannelScheduler, route scheduler.ChannelRouteRef, upstream *config.UpstreamConfig) compactRoute {
	kind := scheduler.ChannelKind(route.Kind)
	return compactRoute{
		index: route.Index, apiType: common.ChannelAPIType(kind),
		metricsService: scheduler.NormalizedMetricsServiceType(kind, upstream.ServiceType),
		manager:        s.GetMetricsManagerForRoute(route), logs: s.GetChannelLogStoreForRoute(route),
	}
}

func tryCompactChannelWithAllKeys(
	c *gin.Context,
	upstream *config.UpstreamConfig,
	physicalRoute scheduler.ChannelRouteRef,
	requestModel string,
	cfgManager *config.ConfigManager,
	channelScheduler *scheduler.ChannelScheduler,
	bodyBytes []byte,
	envCfg *config.EnvConfig,
	sessionManager *session.SessionManager,
) (bool, string) {
	if upstream == nil || len(upstream.APIKeys) == 0 {
		return false, ""
	}
	route := newCompactRoute(channelScheduler, physicalRoute, upstream)
	var nativeErr *compactError
	outbound := 0
	for _, local := range []bool{false, true} {
		if !local && needsLocalCompact(upstream) {
			continue
		}
		source := compactModelSource(upstream, requestModel, local)
		if !channelScheduler.AdmitsDerivedModel(c.Request.Context(), physicalRoute, upstream, source) {
			continue
		}
		target := compactModelTarget(upstream, requestModel, local)
		var keySource []string
		if upstream.HasKeyModelMapping(source) {
			keySource = []string{source}
		}
		excluded := compactKeyExclusions(upstream, target, keySource...)
		for {
			apiKey, err := common.NextCompactKey(c, cfgManager, physicalRoute, upstream, excluded, target, keySource...)
			if err != nil {
				break
			}
			excluded[apiKey] = true
			keyUpstream := compactUpstreamForKey(upstream, apiKey)
			baseURL := keyUpstream.BaseURL
			actual, scope := upstream.ResolveKeyModel(source, apiKey)
			if len(keySource) != 0 && (!channelScheduler.AllowsExecutionModel(physicalRoute, source, actual) ||
				scope != "" && !common.ManualModelAvailable(upstream.ChannelUID, baseURL, apiKey, actual)) {
				continue
			}
			target := actual
			attemptStart := time.Now()
			metricsKey := metrics.GenerateMetricsIdentityKey(baseURL, apiKey, route.metricsService)
			recordLog := func(status int, success bool, errorInfo string) {
				common.RecordChannelLog(route.logs, metricsKey, route.index, target, requestModel, status, time.Since(attemptStart).Milliseconds(), success, apiKey, baseURL, errorInfo, route.apiType, outbound > 0, upstream.Name)
				outbound++
			}
			var success bool
			var compactErr *compactError
			if local {
				success, compactErr = tryLocalCompactWithKey(c, keyUpstream, apiKey, target, bodyBytes, envCfg, sessionManager, route)
			} else {
				var fallback bool
				success, compactErr, fallback = tryNativeCompact(c, keyUpstream, apiKey, requestModel, target, bodyBytes, envCfg, route, func(status int, body []byte, retryAfter string) {
					route.manager.RecordFailureWithClass(baseURL, apiKey, route.metricsService, target, compactFailureClass(status, retryAfter, body))
					recordLog(status, false, string(body))
				})
				if fallback {
					// Continue through the native pool before trying local-only Keys.
					nativeErr = compactErr
					continue
				}
			}
			if success {
				recordLog(http.StatusOK, true, "")
				route.manager.RecordSuccessWithUsage(baseURL, apiKey, route.metricsService, target, nil)
				return true, apiKey
			}
			if compactErr == nil {
				continue
			}
			if !compactErr.notSent {
				class := metrics.FailureClassNonRetryable
				if compactErr.shouldFailover {
					cfgManager.MarkKeyAsFailed(apiKey, route.apiType)
					class = compactFailureClass(compactErr.status, "", compactErr.body)
				}
				route.manager.RecordFailureWithClass(baseURL, apiKey, route.metricsService, target, class)
				recordLog(compactErr.status, false, compactErr.errorInfo())
				nativeErr = nil
			}
			if !compactErr.shouldFailover {
				c.Data(compactErr.status, "application/json", compactErr.body)
				return true, ""
			}
		}
	}
	if nativeErr != nil && !nativeErr.shouldFailover {
		c.Data(nativeErr.status, "application/json", nativeErr.body)
		return true, ""
	}
	return false, ""
}

// tryNativeCompact reports whether a failed native call may fall back locally.
func tryNativeCompact(
	c *gin.Context,
	upstream *config.UpstreamConfig,
	apiKey, requestModel, targetModel string,
	bodyBytes []byte,
	envCfg *config.EnvConfig,
	route compactRoute,
	recordNativeFailure func(int, []byte, string),
) (bool, *compactError, bool) {
	if targetModel != requestModel {
		mappedBody, err := sjson.SetBytes(bodyBytes, "model", targetModel)
		if err != nil {
			return false, &compactError{status: http.StatusBadRequest, body: []byte(`{"error":"解析 compact 请求失败"}`), notSent: true, err: err}, false
		}
		bodyBytes = mappedBody
	}
	request, err := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, buildCompactURL(upstream), bytes.NewReader(bodyBytes))
	if err != nil {
		return false, &compactError{status: 500, body: []byte(`{"error":"创建请求失败"}`), shouldFailover: true, notSent: true, err: err}, false
	}

	request.Header = utils.PrepareUpstreamHeaders(c, request.URL.Host)
	request.Header.Del("authorization")
	request.Header.Del("x-api-key")
	utils.SetAuthenticationHeaderWithOverride(request.Header, apiKey, upstream.AuthHeader)
	request.Header.Set("Content-Type", "application/json")
	utils.ApplyCustomHeaders(request.Header, upstream.CustomHeaders)
	request = common.WithRequestLogContext(request, c)

	resp, err, denied, finish := sendCompactAttempt(request, upstream, apiKey, targetModel, route, envCfg, false)
	common.SetCompactAttemptTelemetry(c, targetModel, denied == nil && (resp != nil || err != nil))
	if finish != nil {
		defer finish(false)
	}
	if denied != nil {
		return false, denied, false
	}
	if err != nil {
		if c.Request.Context().Err() != nil {
			return false, &compactError{status: 499, notSent: true, err: err}, false
		}
		recordNativeFailure(http.StatusBadGateway, []byte(err.Error()), "")
		common.RequestLogf(c, "[Compact-Local] 原生 compact 请求失败: %v", err)
		return false, &compactError{status: http.StatusBadGateway, shouldFailover: true, notSent: true, err: err}, true
	}
	defer errutil.IgnoreDeferred(resp.Body.Close)

	respBody, _ := io.ReadAll(resp.Body)
	respBody = utils.DecompressGzipIfNeeded(resp, respBody)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		recordNativeFailure(resp.StatusCode, respBody, resp.Header.Get("Retry-After"))
		common.RequestLogf(c, "[Compact-Local] 原生 compact 失败: status=%d", resp.StatusCode)
		shouldFailover, _ := common.ShouldRetryWithNextKeyWithLogTag(resp.StatusCode, respBody, route.apiType, common.RequestLogTag(c))
		return false, &compactError{status: resp.StatusCode, body: respBody, shouldFailover: shouldFailover, notSent: true}, true
	}

	// 原生 compact 返回也规范化为单个 message item，避免 reasoning item 破坏 Codex compaction v2 解析。
	respBody = normalizeCompactResponseBody(respBody)
	utils.ForwardResponseHeaders(resp.Header, c.Writer)
	c.Data(resp.StatusCode, "application/json", respBody)
	finish(true)
	return true, nil, false
}

func extractCompactRequestModel(bodyBytes []byte) string {
	if len(bodyBytes) == 0 {
		return ""
	}

	var req types.ResponsesRequest
	if err := json.Unmarshal(bodyBytes, &req); err != nil {
		return ""
	}
	return req.Model
}

// buildCompactURL 构建 compact 端点 URL
func buildCompactURL(upstream *config.UpstreamConfig) string {
	baseURL := strings.TrimSuffix(upstream.BaseURL, "/")
	versionPattern := regexp.MustCompile(`/v\d+[a-z]*$`)
	if versionPattern.MatchString(baseURL) {
		return baseURL + "/responses/compact"
	}
	return baseURL + "/v1/responses/compact"
}
