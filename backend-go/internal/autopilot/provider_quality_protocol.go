package autopilot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/errutil"
	"github.com/BenedictKing/ccx/internal/httpclient"
	"github.com/BenedictKing/ccx/internal/utils"
)

func (p *ProviderQualityProbe) runSample(
	ctx context.Context,
	profile *KeyEndpointProfile,
	upstream *config.UpstreamConfig,
	apiKey string,
	modelID string,
	index int,
) ProviderQualitySampleResult {
	sample := ProviderQualitySampleResult{Index: index}
	req, err := buildProviderQualityRequest(ctx, profile, upstream, apiKey, modelID)
	if err != nil {
		sample.ErrorCode = "request_build_failed"
		return sample
	}

	reqCtx, cancel := context.WithTimeout(req.Context(), p.config.RequestTimeout)
	defer cancel()
	req = req.WithContext(reqCtx)
	// One budget unit permits one POST. The direct-first transport only
	// falls back when it can obtain another body via GetBody.
	req.GetBody = nil
	client := *httpclient.GetManager().GetClient(httpclient.ClientOptions{
		Stream:            true,
		Insecure:          upstream.InsecureSkipVerify,
		ProxyURL:          upstream.ProxyURL,
		ProxyPreferDirect: upstream.ProxyPreferDirect,
	})
	// Change only the local client copy, not the cached business client.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	start := time.Now()
	resp, err := client.Do(req)
	sample.LatencyMs = time.Since(start).Milliseconds()
	if err != nil {
		if reqCtx.Err() == context.DeadlineExceeded {
			sample.ErrorCode = "request_timeout"
		} else if reqCtx.Err() == context.Canceled {
			sample.ErrorCode = "request_cancelled"
		} else {
			sample.ErrorCode = "request_failed"
		}
		return sample
	}
	defer errutil.IgnoreDeferred(resp.Body.Close)
	sample.StatusCode = resp.StatusCode

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		sample.ErrorCode = fmt.Sprintf("upstream_http_%d", resp.StatusCode)
		return sample
	}

	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if mediaType != "text/event-stream" {
		sample.ErrorCode = "stream_unsupported"
		return sample
	}
	text, first, code := readProviderQualityStream(resp.Body, p.config.MaxResponseBody, strings.ToLower(strings.TrimSpace(profile.ServiceType)), start)
	sample.FirstContentMs = first
	if code != "" {
		sample.ErrorCode = code
		if code == "response_read_failed" {
			if reqCtx.Err() == context.DeadlineExceeded {
				sample.ErrorCode = "request_timeout"
			} else if reqCtx.Err() == context.Canceled {
				sample.ErrorCode = "request_cancelled"
			}
		}
		return sample
	}
	sample.Dimensions, sample.Evidence, sample.Score = scoreProviderQualityOutput(text, *first)
	return sample
}

func buildProviderQualityRequest(
	ctx context.Context,
	profile *KeyEndpointProfile,
	upstream *config.UpstreamConfig,
	apiKey string,
	modelID string,
) (*http.Request, error) {
	serviceType := strings.ToLower(strings.TrimSpace(profile.ServiceType))
	baseURL := strings.TrimSpace(profile.BaseURL)
	if baseURL == "" {
		baseURL = upstream.GetEffectiveBaseURL()
	}

	var (
		targetURL string
		payload   any
	)
	switch serviceType {
	case "claude", "messages":
		targetURL = buildVersionedProbeURL(baseURL, "/messages")
		body := map[string]any{
			"stream":     true,
			"model":      modelID,
			"max_tokens": providerQualityMaxOutputTokens,
			"messages": []map[string]string{
				{"role": "user", "content": providerQualityCanaryPrompt},
			},
		}
		applyProviderQualityReasoningControl(body, serviceType, modelID, upstream)
		payload = body
	case "openai", "openai-chat", "chat":
		targetURL = buildVersionedProbeURL(baseURL, "/chat/completions")
		body := map[string]any{
			"stream": true,
			"model":  modelID,
			"messages": []map[string]string{
				{"role": "user", "content": providerQualityCanaryPrompt},
			},
			"max_completion_tokens": providerQualityMaxOutputTokens,
		}
		applyProviderQualityReasoningControl(body, serviceType, modelID, upstream)
		payload = body
	case "responses", "codex":
		targetURL = buildVersionedProbeURL(baseURL, "/responses")
		body := map[string]any{
			"stream":            true,
			"model":             modelID,
			"input":             providerQualityCanaryPrompt,
			"max_output_tokens": providerQualityMaxOutputTokens,
		}
		applyProviderQualityReasoningControl(body, serviceType, modelID, upstream)
		payload = body
	case "gemini":
		targetURL = buildGeminiProviderQualityURL(baseURL, modelID)
		payload = map[string]any{
			"contents": []map[string]any{
				{
					"role":  "user",
					"parts": []map[string]string{{"text": providerQualityCanaryPrompt}},
				},
			},
			"generationConfig": map[string]any{
				"maxOutputTokens": providerQualityMaxOutputTokens,
			},
		}
	default:
		return nil, fmt.Errorf("不支持的 serviceType: %s", profile.ServiceType)
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("序列化探测请求失败: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("构建探测请求失败: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "CCX-Autopilot-ProviderQuality-Probe/2")

	switch serviceType {
	case "claude", "messages":
		utils.ApplyCustomHeaders(req.Header, upstream.CustomHeaders)
		utils.SetAuthenticationHeaderWithOverride(req.Header, apiKey, upstream.AuthHeader)
		req.Header.Set("anthropic-version", "2023-06-01")
	case "gemini":
		if utils.HasAuthenticationHeaderOverride(upstream.AuthHeader) {
			utils.SetAuthenticationHeaderWithOverride(req.Header, apiKey, upstream.AuthHeader)
		} else {
			utils.SetGeminiAuthenticationHeader(req.Header, apiKey)
		}
		utils.ApplyCustomHeaders(req.Header, upstream.CustomHeaders)
	default:
		utils.SetAuthenticationHeaderWithOverride(req.Header, apiKey, upstream.AuthHeader)
		utils.ApplyCustomHeaders(req.Header, upstream.CustomHeaders)
	}
	req.Header.Set("Accept", "text/event-stream")
	return req, nil
}

func applyProviderQualityReasoningControl(body map[string]any, serviceType, modelID string, upstream *config.UpstreamConfig) {
	resolved := config.ResolveUpstreamCapability(modelID, upstream, nil)
	if !resolved.Known || len(resolved.Capability.ReasoningEfforts) == 0 {
		return
	}
	effort := lowestProviderQualityReasoningEffort(resolved.Capability.ReasoningEfforts)
	switch serviceType {
	case "claude", "messages":
		if config.ThinkingModeRejectsManualControl(resolved.Capability.ThinkingMode) {
			// adaptive_only 与 adaptive_always_on 模型不接受手动 enabled/disabled，沿用上游默认。
			// 与 rewriteOutboundEffort 共用同一判定，避免两处漂移。
			return
		}
		switch resolved.Capability.ThinkingMode {
		case "adaptive":
			body["output_config"] = map[string]any{"effort": effort}
		case "thinking":
			body["thinking"] = map[string]any{"type": "enabled", "effort": effort}
		default:
			// MiMo 等可返回 reasoning_content、但未声明 Claude thinking 模式的兼容端点，
			// 使用与 capability-test 相同的关闭策略，避免固定 canary 被隐藏思考耗尽。
			body["thinking"] = map[string]any{"type": "disabled"}
		}
	case "openai", "openai-chat", "chat":
		body["reasoning_effort"] = effort
	case "responses", "codex":
		body["reasoning"] = map[string]any{"effort": effort}
	}
}

func lowestProviderQualityReasoningEffort(efforts []string) string {
	for _, preferred := range []string{"none", "off", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"} {
		for _, effort := range efforts {
			if strings.EqualFold(strings.TrimSpace(effort), preferred) {
				return preferred
			}
		}
	}
	return strings.TrimSpace(efforts[0])
}

func buildGeminiProviderQualityURL(baseURL, modelID string) string {
	skipVersionPrefix := strings.HasSuffix(baseURL, "#")
	if skipVersionPrefix {
		baseURL = strings.TrimSuffix(baseURL, "#")
	}
	baseURL = strings.TrimSuffix(baseURL, "/")
	if !verifyVersionPattern.MatchString(baseURL) && !skipVersionPrefix {
		baseURL += "/v1beta"
	}
	return fmt.Sprintf("%s/models/%s:streamGenerateContent?alt=sse", baseURL, url.PathEscape(modelID))
}
