package common

import (
	"context"
	"fmt"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/gin-gonic/gin"
)

// MultiChannelAttemptResult 描述一次"选中渠道"的尝试结果（用于多渠道 failover 外壳复用）。
type MultiChannelAttemptResult struct {
	Route             scheduler.ChannelRouteRef
	Handled           bool
	Attempted         bool
	SuccessKey        string
	SuccessBaseURLIdx int
	FailoverError     *FailoverError
	Usage             *types.Usage
	LastError         error
	ResponseText      string
	// AlsoFailedRoutes 竞速场景下与主尝试同时失败的真实影子路由：
	// 外壳需一并写入 failedRoutes，避免后续轮次重选到已失败的影子渠道。
	AlsoFailedRoutes []scheduler.ChannelRouteKey
	shadowAttempted  bool // A racing shadow reached transport in an unhandled round.
}

const channelFallbackRetryKey = "ccx.channel_log.fallback_retry"

// IsFallbackRetry reports whether a previous routing round dispatched upstream.
func IsFallbackRetry(c *gin.Context) bool { return c.GetBool(channelFallbackRetryKey) }

// TrySelectedChannelFunc 尝试一次选中的渠道，返回该渠道的尝试结果。
// c 是本次尝试的分支 gin context：主分支为主请求 context，竞速影子分支为其副本。
type TrySelectedChannelFunc func(c *gin.Context, selection *scheduler.SelectionResult) MultiChannelAttemptResult

// OnMultiChannelHandledFunc 在请求被"处理完成"时回调（成功或非 failover 错误都会触发）。
type OnMultiChannelHandledFunc func(selection *scheduler.SelectionResult, result MultiChannelAttemptResult)

type pendingRoutingAttempt struct {
	route           scheduler.ChannelRouteRef
	selection       *scheduler.SelectionResult
	result          MultiChannelAttemptResult
	duration        time.Duration
	channelFallback bool
}

// HandleAllFailedFunc 处理"所有渠道都失败"的返回逻辑（不同入口可能有不同错误格式）。
type HandleAllFailedFunc func(c *gin.Context, failoverErr *FailoverError, lastError error)

// HandleMultiChannelFailover 处理多渠道 failover 外壳逻辑（选渠道 + 聚合错误 + Trace 亲和）。
// 具体"渠道内 Key/BaseURL 轮转"由 trySelectedChannel 实现（通常调用 TryUpstreamWithAllKeys）。
func HandleMultiChannelFailover(
	c *gin.Context,
	envCfg *config.EnvConfig,
	channelScheduler *scheduler.ChannelScheduler,
	kind scheduler.ChannelKind,
	apiType string,
	userID string,
	model string,
	isStream bool,
	agentRole string,
	trySelectedChannel TrySelectedChannelFunc,
	onHandled OnMultiChannelHandledFunc,
	handleAllFailed HandleAllFailedFunc,
) {
	HandleMultiChannelFailoverWithContextRequirement(c, envCfg, channelScheduler, kind, apiType, userID, model, nil, isStream, agentRole, trySelectedChannel, onHandled, handleAllFailed)
}

// HandleMultiChannelFailoverWithContextRequirement 处理带上下文需求的多渠道 failover。
// agentRole 用于角色感知 override 查找与 trace affinity 隔离（"" | "main" | "subagent"）。
func HandleMultiChannelFailoverWithContextRequirement(
	c *gin.Context,
	envCfg *config.EnvConfig,
	channelScheduler *scheduler.ChannelScheduler,
	kind scheduler.ChannelKind,
	apiType string,
	userID string,
	model string,
	contextRequirement *scheduler.ContextRequirement,
	isStream bool,
	agentRole string,
	trySelectedChannel TrySelectedChannelFunc,
	onHandled OnMultiChannelHandledFunc,
	handleAllFailed HandleAllFailedFunc,
) {
	HandleMultiChannelFailoverWithSelectionFilter(
		c,
		envCfg,
		channelScheduler,
		kind,
		apiType,
		userID,
		model,
		contextRequirement,
		isStream,
		agentRole,
		nil,
		trySelectedChannel,
		onHandled,
		handleAllFailed,
	)
}

func HandleMultiChannelFailoverWithSelectionFilter(
	c *gin.Context,
	envCfg *config.EnvConfig,
	channelScheduler *scheduler.ChannelScheduler,
	kind scheduler.ChannelKind,
	apiType string,
	userID string,
	model string,
	contextRequirement *scheduler.ContextRequirement,
	isStream bool,
	agentRole string,
	candidateFilter scheduler.CandidateFilterFunc,
	trySelectedChannel TrySelectedChannelFunc,
	onHandled OnMultiChannelHandledFunc,
	handleAllFailed HandleAllFailedFunc,
) {
	if c == nil || envCfg == nil || channelScheduler == nil || trySelectedChannel == nil {
		return
	}
	if handleAllFailed == nil {
		handleAllFailed = func(c *gin.Context, failoverErr *FailoverError, lastError error) {
			HandleAllChannelsFailed(c, failoverErr, lastError, apiType)
		}
	}
	requestStartedAt := time.Now()

	// 生成服务端逻辑请求关联 ID（贯穿所有渠道尝试和 trace）
	correlation := EnsureRequestCorrelation(c)
	ensureAttemptChainState(c)

	// 该外壳是 route-aware 调用方：失败集合只按物理路由记录，避免不同 kind
	// 的相同 index 相互污染。旧 SelectChannel/SelectionOptions 调用方仍可显式传 FailedChannels。
	failedRoutes := make(map[scheduler.ChannelRouteKey]bool)
	var lastError error
	var lastFailoverError *FailoverError
	// A real upstream failure outranks a capacity rejection irrespective of
	// attempt order; only all-capacity attempts may yield a capacity 400.
	var capacityError error
	hasImageContent := false
	requestBody := GetEffectiveRequestBody(c, nil)
	if len(requestBody) > 0 {
		hasImageContent = HasImageContent(c, requestBody)
	}
	profile := EnsureAutopilotRequestProfile(c, kind, model, "", userID, requestBody)
	routing := channelScheduler.GetConfigManager().GetAutopilotRouting()
	var globalKeys *scheduler.GlobalKeyState
	if autopilot.ManualOrderPreference(routing, &profile) != "" && autopilot.GlobalKeyRequestAllowed(kind, profile.Operation, requestBody) {
		affinity, proof := lookupGlobalKeyAffinity(c, channelScheduler, userID, profile)
		globalKeys = &scheduler.GlobalKeyState{Affinity: affinity}
		if proof != nil && kind == scheduler.ChannelKindResponses && !isStream && len(requestBody) <= maxGlobalCacheBody {
			globalKeys.MatchCacheAffinity = func(candidate scheduler.GlobalKeyCandidate, upstream *config.UpstreamConfig) bool {
				if !proof.until.After(time.Now()) {
					return false
				}
				digest, ok := previewGlobalCacheBody(c, requestBody, model, channelScheduler.GetConfigManager(), upstream, candidate)
				return ok && digest == proof.digest
			}
		}
	}
	recheck := routing.EffectiveLatencyRecheck()
	trialAllowed := isStream && (routing.LatencyRecheck != nil || kind == scheduler.ChannelKindResponses) && recheck.Enabled && allowSoftTrial(c, requestBody, correlation, recheck.SamplePercent)

	// Same-kind candidates are already unique by physical route today. Keeping the bound
	// separate from failedRoutes makes Phase 4 able to replace it with a deduplicated
	// cross-kind candidate count without changing the attempt loop contract.
	maxChannelAttempts := channelScheduler.GetActiveChannelCount(kind)
	if (kind == scheduler.ChannelKindMessages || kind == scheduler.ChannelKindResponses) && c.Param("routePrefix") == "" && c.GetHeader("X-Channel") == "" {
		maxChannelAttempts = channelScheduler.GetFederatedCandidateCount(kind)
	}
	// A later retry can discover overflow routes after capacity learning changes.
	// Bound the loop by configured physical routes, not the first selection's
	// (possibly smaller) candidate snapshot; failedRoutes prevents repeats.
	if (kind == scheduler.ChannelKindChat || kind == scheduler.ChannelKindMessages || kind == scheduler.ChannelKindResponses || kind == scheduler.ChannelKindGemini) && c.Param("routePrefix") == "" && c.GetHeader("X-Channel") == "" {
		if total := channelScheduler.GetOverflowRouteCount(); total > maxChannelAttempts {
			maxChannelAttempts = total
		}
	}
	var pendingOutcome *pendingRoutingAttempt
	priorDispatch := false

	for channelAttempt := 0; ; {
		// A configuration update may add routes after the request began. Expand
		// only at the iteration boundary; failedRoutes still bounds repeated sends.
		if (kind == scheduler.ChannelKindChat || kind == scheduler.ChannelKindMessages || kind == scheduler.ChannelKindResponses || kind == scheduler.ChannelKindGemini) && c.Param("routePrefix") == "" && c.GetHeader("X-Channel") == "" {
			if total := channelScheduler.GetOverflowRouteCount(); total > maxChannelAttempts {
				maxChannelAttempts = total
			}
		}
		if channelAttempt >= maxChannelAttempts {
			break
		}
		// 检查客户端是否已断开连接
		select {
		case <-c.Request.Context().Done():
			if pendingOutcome != nil {
				pendingOutcome.result.LastError = context.Canceled
				notifyRoutingOutcome(pendingOutcome.selection, buildRoutingOutcome(
					c, pendingOutcome.selection, pendingOutcome.result, true,
					pendingOutcome.channelFallback, requestStartedAt, time.Since(requestStartedAt),
				))
			}
			if envCfg.ShouldLog("info") {
				RequestLogf(c, "[%s-Cancel] 请求已取消，停止渠道 failover", apiType)
			}
			return
		default:
			// 继续正常流程
		}

		selectionOpts := scheduler.SelectionOptions{
			UserID:             userID,
			FailedRoutes:       failedRoutes,
			GlobalKeys:         globalKeys,
			Kind:               kind,
			Model:              model,
			RoutePrefix:        c.Param("routePrefix"),
			ChannelName:        c.GetHeader("X-Channel"),
			ContextRequirement: contextRequirement,
			HasImageContent:    hasImageContent,
			AgentRole:          agentRole,
			CandidateFilter:    candidateFilter,
		}
		if channelAttempt == 0 && trialAllowed {
			selectionOpts.LatencyTrialSampled = true
			selectionOpts.LatencyRecheck = chooseSoftTrial
			trialAllowed = false // one opportunity per logical request, even when not dispatched
		}
		selection, err := channelScheduler.SelectChannelWithOptions(c.Request.Context(), selectionOpts)
		if err != nil {
			// 上下文溢出的跨协议重定向已前移到调度器内部（容量错误分支注入
			// OverflowRedirect 候选），外壳不再二次改写模型。
			if envCfg.ShouldLog("debug") {
				if trace, ok := scheduler.SelectionTraceFromError(err); ok {
					RequestLogf(c, "[%s-Select-Trace] outcome=failed attempt=%d %s", apiType, channelAttempt+1, scheduler.FormatSelectionTraceDetailed(trace))
				}
			}
			if _, capacity := scheduler.AsContextCapacityError(err); capacity {
				capacityError = err
			} else if lastFailoverError == nil {
				lastError = err
			}
			break
		}
		if channelAttempt == 0 && selection.CandidateCount > 0 && selection.CandidateCount > maxChannelAttempts {
			maxChannelAttempts = selection.CandidateCount
		}

		// 新渠道已经成功选出，上一渠道失败由“请求终态”降为“中间尝试失败”。
		if pendingOutcome != nil {
			notifyRoutingOutcome(pendingOutcome.selection, buildRoutingOutcome(
				c, pendingOutcome.selection, pendingOutcome.result, false,
				false, requestStartedAt, pendingOutcome.duration,
			))
			pendingOutcome = nil
		}

		upstream := selection.Upstream
		channelIndex := selection.ChannelIndex

		// 将 Autopilot trace UID 写入 gin context，供 ChannelLog 关联
		if selection.AutopilotTraceUID != "" {
			c.Set("ccx.autopilot_trace_uid", selection.AutopilotTraceUID)
			if selection.Reason != scheduler.LatencyRecheckReason {
				notifySchedulerDecision(selection)
			}
		}

		if envCfg.ShouldLog("info") && upstream != nil {
			RequestLogf(c, "[%s-Select] 选择渠道: [%d] %s (原因: %s, 尝试 %d/%d)",
				apiType, channelIndex, upstream.Name, selection.Reason, channelAttempt+1, maxChannelAttempts)
		}
		if envCfg.ShouldLog("debug") {
			if summary := scheduler.FormatSelectionTraceDetailed(selection.Trace); summary != "" {
				RequestLogf(c, "[%s-Select-Trace] outcome=selected attempt=%d %s", apiType, channelAttempt+1, summary)
			}
		}

		resetAutopilotAttemptTelemetry(c)
		// Snapshot before launching branches: racing within this round is not a retry.
		c.Set(channelFallbackRetryKey, priorDispatch)
		attemptStartedAt := time.Now()

		// 竞速编排：未启用时行为等同直接调用 trySelectedChannel；
		// 启用后主分支与影子分支竞速，返回实际服务请求的 selection 与结果。
		reasoningNeed := false
		reasoningEffort := ""
		if profile, ok := autopilot.RequestProfileFromContext(c.Request.Context()); ok {
			reasoningNeed = profile.ReasoningNeed
			if profile.ClientEffortExplicit {
				reasoningEffort = string(profile.ClientEffort)
			}
		}
		var result MultiChannelAttemptResult
		if selection.GlobalKeyAttempt != nil || selection.GlobalKeyFallback {
			c.Set(globalKeyStateContext, globalKeys)
			c.Set(globalKeyFailedGroupContext, "")
			c.Set(globalKeyReportedCacheContext, false)
			result = trySelectedChannel(c, selection)
			if result.SuccessKey != "" && result.LastError == nil && result.Handled && selection.GlobalKeyAttempt != nil {
				rememberGlobalKeyAffinity(c, channelScheduler, userID, profile, *selection.GlobalKeyAttempt)
			}
		} else if target := selection.LatencyRecheck; target != nil && selection.Reason == scheduler.LatencyRecheckReason {
			var reservedAt time.Time
			trial := &softTrialAttempt{target: target, budget: softTrialBudget, reserve: func() bool {
				reservedAt = time.Now()
				return channelScheduler.ReserveLatencyRecheck(selection.Route.ChannelUID, target.CostUSD, reservedAt)
			}}
			result = runSoftTrial(c, selection, trial, trySelectedChannel)
			success := result.SuccessKey != "" && result.LastError == nil
			if trial.reserved {
				// Keep the estimated spend, but do not count a caller limit or cancel against channel failures.
				neutral := !trial.sent || trial.outcome == "terminal_request_error" || trial.outcome == "output_limit" || trial.outcome == "client_cancelled"
				channelScheduler.FinishLatencyRecheck(selection.Route.ChannelUID, success || neutral, reservedAt, time.Now())
			}
			result.Attempted = trial.sent
			if selection.Trace != nil {
				selection.Trace.LatencyTrial = &scheduler.LatencyTrialTrace{Reserved: trial.reserved, ResponseReceived: trial.received, TargetUID: selection.Route.ChannelUID, Attempted: trial.sent, Succeeded: success, Fallback: !result.Handled, Committed: trial.committed, Reason: trial.outcome, CorrelationID: correlation}
				notifySchedulerDecision(selection)
			}
			RequestLogf(c, "[Latency-Recheck] target=%s attempted=%t success=%t fallback=%t committed=%t cause=%s", selection.Route.ChannelUID, trial.sent, success, !result.Handled, trial.committed, trial.outcome)
		} else {
			selection, result = RunRacingAttempt(c, trySelectedChannel, RacingAttemptInput{
				Ctx:              c.Request.Context(),
				EnvCfg:           envCfg,
				CfgManager:       channelScheduler.GetConfigManager(),
				Scheduler:        channelScheduler,
				Kind:             kind,
				Model:            model,
				ReasoningNeed:    reasoningNeed,
				ReasoningEffort:  reasoningEffort,
				IsStream:         isStream,
				HasImageContent:  hasImageContent,
				SelectionOptions: selectionOpts,
				Selection:        selection,
				AttemptStartedAt: attemptStartedAt,
				RequestStartedAt: requestStartedAt,
			})
		}
		attemptDuration := time.Since(attemptStartedAt)
		if (selection.GlobalKeyAttempt != nil || selection.GlobalKeyFallback) && c.Writer.Written() {
			result.Handled = true
		}
		if result.Handled {
			notifyRoutingOutcome(selection, buildRoutingOutcome(
				c, selection, result, true, channelAttempt > 0,
				requestStartedAt, time.Since(requestStartedAt),
			))
			lastUserMsg, _ := c.Get("lastUserMessage")
			lastUserMsgStr, _ := lastUserMsg.(string)
			lastUserMsgs, _ := c.Get("lastUserMessages")
			lastUserMessages, _ := lastUserMsgs.([]string)
			userMsgCount, _ := c.Get("userMessageCount")
			userMsgCountInt, _ := userMsgCount.(int)

			// 只有真正成功的普通请求才设置 Trace 亲和并追踪对话；title 请求没有用户消息，不污染卡片状态。
			if result.SuccessKey != "" && (lastUserMsgStr != "" || userMsgCountInt > 0) {
				// 含图请求成功不写普通 Trace 亲和，避免一次视觉请求覆盖文本亲和
				if selection.GlobalKeyAttempt == nil && !selection.GlobalKeyFallback && selection.Reason != scheduler.LatencyRecheckReason && (kind == scheduler.ChannelKindImages || !HasImageContentCached(c)) {
					// subagent 使用隔离的亲和 key，避免覆盖主对话亲和
					affinityUserID := userID
					if agentRole == "subagent" {
						affinityUserID = userID + ":subagent"
					}
					channelScheduler.SetTraceAffinityRouteForRequirement(affinityUserID, selection.Route, kind, contextRequirement)
				}
				channelName := ""
				if upstream != nil {
					channelName = upstream.Name
				}
				channelScheduler.TrackConversationWithMessages(kind, userID, model, channelIndex, channelName, "", lastUserMsgStr, lastUserMessages, userMsgCountInt, agentRole, AgentContextFromGin(c))
				if envCfg.ShouldLog("debug") {
					RequestLogf(c, "[%s-Conversation-Debug] 已追踪对话: kind=%s, user=%s, model=%s, channel=%d, userMessages=%d, hasFallbackTitle=%t",
						apiType, kind, scheduler.MaskUserIDForLog(userID), model, channelIndex, userMsgCountInt, lastUserMsgStr != "")
				}
			}
			if onHandled != nil {
				onHandled(selection, result)
			}
			return
		}

		priorDispatch = priorDispatch || result.Attempted || result.shadowAttempted
		if selection.Reason == scheduler.LatencyRecheckReason && !result.Attempted {
			// No transport: keep every route and every ordinary failover slot.
			continue
		}
		// A trial only proves one endpoint/key tuple failed. Re-enter ordinary
		// selection once and let the sender skip that tuple while checking the
		// remaining endpoint/key bindings. No ordinary attempt slot is consumed here.
		retryOtherKeys := selection.Reason == scheduler.LatencyRecheckReason && selection.LatencyRecheck != nil && result.Attempted
		if selection.GlobalKeyAttempt != nil {
			globalKeys.Record(*selection.GlobalKeyAttempt, result.Attempted, c.GetString(globalKeyFailedGroupContext))
		} else if retryOtherKeys {
			c.Set(skippedTrialKey, selection.LatencyRecheck)
		} else {
			failedRoutes[selection.Route.Key()] = true
		}
		for _, routeKey := range result.AlsoFailedRoutes {
			failedRoutes[routeKey] = true
		}

		if result.FailoverError != nil {
			lastFailoverError = result.FailoverError
			if upstream != nil {
				lastError = fmt.Errorf("渠道 [%d] %s 失败", channelIndex, upstream.Name)
			} else {
				lastError = fmt.Errorf("渠道 [%d] 失败", channelIndex)
			}
		} else if result.LastError != nil {
			if _, capacity := scheduler.AsContextCapacityError(result.LastError); capacity {
				capacityError = result.LastError
			} else if lastFailoverError == nil {
				lastError = result.LastError
			}
		}

		if result.Attempted && upstream != nil && !retryOtherKeys && selection.GlobalKeyAttempt == nil {
			RequestLogf(c, "[%s-Failover] 警告: 渠道 [%d] %s 所有密钥都失败，尝试下一个渠道", apiType, channelIndex, upstream.Name)
		}
		pendingOutcome = &pendingRoutingAttempt{
			route:           selection.Route,
			selection:       selection,
			result:          result,
			duration:        attemptDuration,
			channelFallback: channelAttempt > 0,
		}
		if !retryOtherKeys && selection.GlobalKeyAttempt == nil {
			channelAttempt++
		}
	}

	RequestLogf(c, "[%s-Error] 所有渠道都失败了", apiType)
	if lastFailoverError == nil && lastError == nil {
		lastError = capacityError
	}
	MarkFailedRequestExhausted(c, lastFailoverError, lastError)
	handleAllFailed(c, lastFailoverError, lastError)
	if pendingOutcome != nil {
		notifyRoutingOutcome(pendingOutcome.selection, buildRoutingOutcome(
			c, pendingOutcome.selection, pendingOutcome.result, true,
			pendingOutcome.channelFallback, requestStartedAt, time.Since(requestStartedAt),
		))
	}
}
