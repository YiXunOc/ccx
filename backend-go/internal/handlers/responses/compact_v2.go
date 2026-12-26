package responses

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/errutil"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/providers"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/BenedictKing/ccx/internal/utils"
	"github.com/gin-gonic/gin"
)

func hasCompactionTrigger(input interface{}) bool {
	items, err := types.ParseResponsesInput(input)
	if err != nil {
		return false
	}
	for _, item := range items {
		if item.Type == "compaction_trigger" {
			return true
		}
	}
	return false
}

func tryLocalCompactV2WithAllKeys(
	c *gin.Context,
	upstream *config.UpstreamConfig,
	channelIndex int,
	requestModel string,
	cfgManager *config.ConfigManager,
	channelScheduler *scheduler.ChannelScheduler,
	channelLogStore *metrics.ChannelLogStore,
	bodyBytes []byte,
	envCfg *config.EnvConfig,
	sessionManager *session.SessionManager,
	routes ...scheduler.ChannelRouteRef,
) (bool, string, *compactError) {
	if upstream == nil || len(upstream.APIKeys) == 0 {
		return false, "", &compactError{status: http.StatusServiceUnavailable, body: []byte(`{"error":"当前渠道未配置 API 密钥"}`), shouldFailover: true}
	}

	physicalRoute := scheduler.ChannelRouteRef{Kind: string(scheduler.ChannelKindResponses), Index: channelIndex, ChannelUID: upstream.ChannelUID}
	if len(routes) > 0 {
		physicalRoute = routes[0]
	}
	route := newCompactRoute(channelScheduler, physicalRoute, upstream)
	targetModel := compactModelTarget(upstream, requestModel, true)
	if !channelScheduler.AdmitsDerivedModel(c.Request.Context(), physicalRoute, upstream, compactModelSource(upstream, requestModel, true)) {
		return false, "", &compactError{status: http.StatusServiceUnavailable, shouldFailover: true, notSent: true}
	}
	failedKeys := compactKeyExclusions(upstream, targetModel)
	var lastErr *compactError

	for attempt := 0; attempt < len(upstream.APIKeys); attempt++ {
		apiKey, err := common.NextCompactKey(c, cfgManager, physicalRoute, upstream, failedKeys, targetModel)
		if err != nil {
			lastErr = &compactError{status: http.StatusServiceUnavailable, body: []byte(`{"error":"所有 API 密钥都不可用"}`), shouldFailover: true, err: err}
			break
		}

		attemptStart := time.Now()
		keyUpstream := compactUpstreamForKey(upstream, apiKey)
		success, compactErr := tryLocalCompactV2WithKey(c, keyUpstream, apiKey, targetModel, bodyBytes, envCfg, sessionManager, route)
		metricsKey := metrics.GenerateMetricsIdentityKey(keyUpstream.BaseURL, apiKey, route.metricsService)
		if success {
			common.RecordChannelLog(channelLogStore, metricsKey, route.index, targetModel, requestModel, http.StatusOK, time.Since(attemptStart).Milliseconds(), true, apiKey, keyUpstream.BaseURL, "", route.apiType, attempt > 0, upstream.Name)
			route.manager.RecordSuccessWithUsage(keyUpstream.BaseURL, apiKey, route.metricsService, targetModel, nil)
			return true, apiKey, nil
		}

		if compactErr != nil {
			lastErr = compactErr
			if compactErr.notSent {
				if compactErr.shouldFailover {
					failedKeys[apiKey] = true
					continue
				}
				c.Data(compactErr.status, "application/json", compactErr.body)
				return true, "", nil
			}
			common.RecordChannelLog(channelLogStore, metricsKey, route.index, targetModel, requestModel, compactErr.status, time.Since(attemptStart).Milliseconds(), false, apiKey, keyUpstream.BaseURL, compactErr.errorInfo(), route.apiType, attempt > 0, upstream.Name)
			route.manager.RecordFailureWithClass(keyUpstream.BaseURL, apiKey, route.metricsService, targetModel, compactFailureClass(compactErr.status, "", compactErr.body))
			if compactErr.shouldFailover {
				failedKeys[apiKey] = true
				cfgManager.MarkKeyAsFailed(apiKey, route.apiType)
				continue
			}
			c.Data(compactErr.status, "application/json", compactErr.body)
			return true, "", nil
		}
	}

	return false, "", lastErr
}

func tryLocalCompactV2WithKey(
	c *gin.Context,
	upstream *config.UpstreamConfig,
	apiKey, targetModel string,
	bodyBytes []byte,
	envCfg *config.EnvConfig,
	sessionManager *session.SessionManager,
	route compactRoute,
) (bool, *compactError) {
	var originalReq types.ResponsesRequest
	if err := json.Unmarshal(bodyBytes, &originalReq); err != nil {
		return false, &compactError{status: 400, body: []byte(`{"error":"解析 compact v2 请求失败"}`), shouldFailover: false, notSent: true, err: err}
	}

	common.RequestLogf(c, "[Compact-V2-Local] serviceType=%s originalModel=%s model=%s stream=%v", upstream.ServiceType, originalReq.Model, targetModel, originalReq.Stream)

	templateStore := getTaskTemplateStoreFromContext(c)
	localBody, err := buildLocalCompactRequestBodyWithLogTag(bodyBytes, originalReq.Stream, sessionManager, common.RequestLogTag(c), targetModel, templateStore)
	if err != nil {
		return false, &compactError{status: 400, body: []byte(fmt.Sprintf(`{"error":"%s"}`, err.Error())), shouldFailover: false, notSent: true, err: err}
	}

	provider := &providers.ResponsesProvider{SessionManager: sessionManager}
	req, _, err := provider.ConvertBodyToProviderRequest(c, upstream, apiKey, localBody, "/v1/responses")
	if err != nil {
		return false, &compactError{status: 500, body: []byte(`{"error":"构建本地 compact v2 上游请求失败"}`), shouldFailover: true, notSent: true, err: err}
	}
	req = common.WithRequestLogContext(req, c)

	resp, err, denied, finish := sendCompactAttempt(req, upstream, apiKey, targetModel, route, envCfg, originalReq.Stream)
	common.SetCompactAttemptTelemetry(c, targetModel, denied == nil && (resp != nil || err != nil))
	if finish != nil {
		defer finish(false)
	}
	if denied != nil {
		return false, denied
	}
	if err != nil {
		if c.Request.Context().Err() != nil {
			return false, &compactError{status: 499, notSent: true, err: err}
		}
		return false, &compactError{status: 502, body: []byte(`{"error":"本地 compact v2 上游请求失败"}`), shouldFailover: true, err: err}
	}
	defer errutil.IgnoreDeferred(resp.Body.Close)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(resp.Body)
		respBody = utils.DecompressGzipIfNeeded(resp, respBody)
		shouldFailover, _ := common.ShouldRetryWithNextKeyWithLogTag(resp.StatusCode, respBody, route.apiType, common.RequestLogTag(c))
		return false, &compactError{status: resp.StatusCode, body: respBody, shouldFailover: shouldFailover}
	}

	var success bool
	var compactErr *compactError
	if originalReq.Stream {
		success, compactErr = handleLocalCompactV2Stream(c, resp, upstream.ServiceType, originalReq, sessionManager)
	} else {
		success, compactErr = handleLocalCompactV2NonStream(c, resp, upstream.ServiceType, originalReq, sessionManager)
	}
	if success && c.Request.Context().Err() == nil {
		finish(true)
	}
	return success, compactErr
}

func buildCompactionV2SSEEvents(resp *types.ResponsesResponse) []string {
	itemPayload := map[string]interface{}{
		"type":         "response.output_item.done",
		"output_index": 0,
		"item":         resp.Output[0],
	}
	completedPayload := map[string]interface{}{
		"type": "response.completed",
		"response": map[string]interface{}{
			"id":         resp.ID,
			"object":     "response",
			"created_at": time.Now().Unix(),
			"status":     resp.Status,
			"model":      resp.Model,
			"output":     resp.Output,
			"usage":      resp.Usage,
		},
	}
	if resp.PreviousID != "" {
		completedPayload["response"].(map[string]interface{})["previous_id"] = resp.PreviousID
	}

	return []string{
		formatResponseSSE("response.output_item.done", itemPayload),
		formatResponseSSE("response.completed", completedPayload),
	}
}

func formatResponseSSE(event string, payload map[string]interface{}) string {
	data, _ := utils.MarshalJSONNoEscape(payload)
	return fmt.Sprintf("event: %s\ndata: %s\n\n", event, data)
}

func responsesUsageFromStreamUsage(usage responsesStreamUsage) types.ResponsesUsage {
	result := types.ResponsesUsage{
		InputTokens:                usage.InputTokens,
		OutputTokens:               usage.OutputTokens,
		TotalTokens:                usage.TotalTokens,
		CacheCreationInputTokens:   usage.CacheCreationInputTokens,
		CacheReadInputTokens:       usage.CacheReadInputTokens,
		CacheCreation5mInputTokens: usage.CacheCreation5mInputTokens,
		CacheCreation1hInputTokens: usage.CacheCreation1hInputTokens,
		CacheTTL:                   usage.CacheTTL,
	}
	if usage.CacheReadInputTokens > 0 && !usage.HasClaudeCache {
		result.InputTokensDetails = &types.InputTokensDetails{CachedTokens: usage.CacheReadInputTokens}
	}
	return result
}

func mustMarshalResponsesRequest(req types.ResponsesRequest) []byte {
	body, err := json.Marshal(req)
	if err != nil {
		return nil
	}
	return bytes.TrimSpace(body)
}
