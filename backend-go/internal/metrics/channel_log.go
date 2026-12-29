package metrics

import (
	"sort"
	"sync"
	"time"

	"github.com/BenedictKing/ccx/internal/types"
)

// ChannelLogUsage 输入包含缓存命中/写入，缓存命中是输入的子集，不重复计入总量。
type ChannelLogUsage struct {
	TotalTokens     int64 `json:"totalTokens"`
	InputTokens     int64 `json:"inputTokens"`
	OutputTokens    int64 `json:"outputTokens"`
	CacheReadTokens int64 `json:"cacheReadTokens"`
}

// UpdateUsage 记录本次尝试的用量；nil 表示上游未提供用量。
func (s *ChannelLogStore) UpdateUsage(metricsKey, requestID string, usage *types.Usage) {
	if s == nil || usage == nil || metricsKey == "" || requestID == "" {
		return
	}
	input, output, creation, cached := extractUsageTokens(usage)
	input += creation + cached
	s.Update(metricsKey, requestID, func(log *ChannelLog) {
		log.Usage = &ChannelLogUsage{TotalTokens: input + output, InputTokens: input, OutputTokens: output, CacheReadTokens: cached}
	})
}

// RequestDeliveryOutcome describes the client-visible logical request, independently of HTTP headers.
type RequestDeliveryOutcome string

const (
	DeliveryCompleted   RequestDeliveryOutcome = "completed"
	DeliveryFailed      RequestDeliveryOutcome = "failed"
	DeliveryCancelled   RequestDeliveryOutcome = "cancelled"
	DeliveryOutputLimit RequestDeliveryOutcome = "output_limit"
	DeliveryUnknown     RequestDeliveryOutcome = "unknown"
)

// ChannelLog 单次上游请求日志
type ChannelLog struct {
	Usage *ChannelLogUsage `json:"usage,omitempty"`

	RequestID                string                 `json:"requestId"` // 请求唯一标识
	ChannelIndex             int                    `json:"-"`         // 创建时的渠道索引（不序列化，仅用于内部排查）
	ChannelName              string                 `json:"-"`         // 创建时的渠道名称（不序列化，用于共享 metricsKey 日志归属）
	MetricsKey               string                 `json:"-"`         // 指标身份键（不序列化，仅用于日志分桶）
	Timestamp                time.Time              `json:"timestamp"`
	Model                    string                 `json:"model"`                             // 实际使用的模型（重定向后）
	OriginalModel            string                 `json:"originalModel,omitempty"`           // 原始请求模型（仅当重定向时有值）
	Operation                string                 `json:"operation,omitempty"`               // Images 端点（generations/edits/variations）
	OriginalReasoningEffort  string                 `json:"originalReasoningEffort,omitempty"` // 原始请求的思考强度
	ActualReasoningEffort    string                 `json:"actualReasoningEffort,omitempty"`   // 实际发往上游的思考强度
	EffortDecisionSource     string                 `json:"effortDecisionSource,omitempty"`    // autopilot | client | passthrough
	EffortClampedByClient    bool                   `json:"effortClampedByClient,omitempty"`   // true if effort clamped by client upper bound
	MappingFailReason        string                 `json:"mappingFailReason,omitempty"`       // 自动映射未命中原因（fail-open 透传原始模型时非空）
	StatusCode               int                    `json:"statusCode"`
	DurationMs               int64                  `json:"durationMs"`
	Success                  bool                   `json:"success"`
	KeyMask                  string                 `json:"keyMask"`
	BaseURL                  string                 `json:"baseUrl"`
	ErrorInfo                string                 `json:"errorInfo"`
	IsRetry                  bool                   `json:"isRetry"`
	AttemptSeq               int                    `json:"attemptSeq,omitempty"`
	RetryCount               int                    `json:"retryCount,omitempty"`
	ChannelRetryCount        int                    `json:"channelRetryCount,omitempty"`
	AttemptKind              string                 `json:"attemptKind,omitempty"`
	RetryOfRequestID         string                 `json:"retryOfRequestId,omitempty"`
	ParallelGroupID          string                 `json:"parallelGroupId,omitempty"`
	RequestTerminal          bool                   `json:"requestTerminal,omitempty"`
	ExpectedAttemptCount     int                    `json:"expectedAttemptCount,omitempty"`
	RequestFinalHTTPStatus   int                    `json:"-"`
	RequestFinalOutcome      RequestDeliveryOutcome `json:"-"`
	RequestRetryCount        int                    `json:"-"`
	RequestChannelRetryCount int                    `json:"-"`
	ChannelUID               string                 `json:"channelUid,omitempty"`
	RequestKind              string                 `json:"requestKind,omitempty"`   // 客户端进入 CCX 的请求协议
	InterfaceType            string                 `json:"interfaceType"`           // 实际发往上游的目标协议
	RequestSource            string                 `json:"requestSource,omitempty"` // 请求来源（proxy/capability_test）
	SelectionReason          string                 `json:"selectionReason,omitempty"`
	SelectionTraceSummary    string                 `json:"selectionTraceSummary,omitempty"`
	RacingRole               string                 `json:"racingRole,omitempty"`   // 竞速角色（primary/shadow，空=未参与竞速）
	RacingStatus             string                 `json:"racingStatus,omitempty"` // 竞速结果（won/lost）

	// 请求生命周期状态
	Status      string     `json:"status"`                // pending/connecting/first_byte/streaming/completed/failed/cancelled
	StartTime   time.Time  `json:"startTime"`             // 请求开始时间
	ConnectedAt *time.Time `json:"connectedAt,omitempty"` // 连接建立时间
	FirstByteAt *time.Time `json:"firstByteAt,omitempty"` // 首字节到达时间
	CompletedAt *time.Time `json:"completedAt,omitempty"` // 请求完成时间

	// 流式超时校准观测值
	FirstContentLatencyMs        int64      `json:"firstContentLatencyMs,omitempty"`        // HTTP 200 后首个有效内容耗时（兼容旧口径）
	AttemptFirstContentLatencyMs int64      `json:"attemptFirstContentLatencyMs,omitempty"` // 本次出站到首个有效内容
	AttemptFirstContentAt        *time.Time `json:"-"`
	MaxStreamIdleMs              int64      `json:"maxStreamIdleMs,omitempty"`   // 首个有效内容后最大上游空闲间隔
	MaxToolCallIdleMs            int64      `json:"maxToolCallIdleMs,omitempty"` // 工具调用阶段最大上游空闲间隔

	// 代理上下文观测（subagent 识别）
	AgentRole       string `json:"agentRole,omitempty"`       // main | subagent
	AgentType       string `json:"agentType,omitempty"`       // codex_subagent | claude_code_subagent
	ParentThreadID  string `json:"parentThreadId,omitempty"`  // Codex parent thread id
	AgentConfidence string `json:"agentConfidence,omitempty"` // exact | heuristic
	SessionID       string `json:"sessionId,omitempty"`       // 扁平化会话标识（用于驾驶舱关联）

	// 代理 Key 掩码（用于成本报表按用户维度分组，由 ProxyAuthMiddleware 写入 gin context）
	ProxyKeyMask string `json:"proxyKeyMask,omitempty"`

	// Trace 关联（§3.5）
	RequestCorrelationID string `json:"requestCorrelationId,omitempty"` // 服务端逻辑请求关联 ID
	AutopilotTraceUID    string `json:"autopilotTraceUid,omitempty"`    // Autopilot trace UID
}

const (
	RequestSourceProxy          = "proxy"
	RequestSourceCapabilityTest = "capability_test"
	RequestSourceHealthCheck    = "healthcheck"
	maxChannelLogs              = 50

	// 请求状态常量
	StatusPending    = "pending"
	StatusConnecting = "connecting"
	StatusFirstByte  = "first_byte"
	StatusStreaming  = "streaming"
	StatusCompleted  = "completed"
	StatusFailed     = "failed"
	StatusCancelled  = "cancelled"
	// StatusRacingLost 竞速败出：影子请求竞速中另一分支更快交付，本分支被放弃。
	// 语义上是主动放弃而非渠道故障，不计失败指标。
	StatusRacingLost = "racing_lost"
)

// 竞速角色/结果常量。
const (
	RacingRolePrimary = "primary"
	RacingRoleShadow  = "shadow"
	RacingStatusWon   = "won"
	RacingStatusLost  = "lost"
)

func isTerminalStatus(status string) bool {
	return status == StatusCompleted || status == StatusFailed || status == StatusCancelled || status == StatusRacingLost
}

// ChannelLogStore 渠道日志存储（内存环形缓冲区）。
// 分桶键与指标统计保持一致：metricsKey = identity(baseURL, apiKey, serviceType)。
type ChannelLogStore struct {
	mu           sync.RWMutex
	logs         map[string][]*ChannelLog          // key: metricsKey
	inFlight     map[string]*ChannelLog            // Includes evicted pending logs until completion or explicit deletion.
	correlations map[string]map[string]*ChannelLog // correlationID -> requestID -> log
}

func NewChannelLogStore() *ChannelLogStore {
	return &ChannelLogStore{
		logs:         make(map[string][]*ChannelLog),
		inFlight:     make(map[string]*ChannelLog),
		correlations: make(map[string]map[string]*ChannelLog),
	}
}

func (s *ChannelLogStore) Record(metricsKey string, log *ChannelLog) {
	if metricsKey == "" {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordLocked(metricsKey, log)
}

func (s *ChannelLogStore) recordLocked(metricsKey string, log *ChannelLog) {
	if log != nil {
		log.MetricsKey = metricsKey
		if log.RequestCorrelationID != "" && log.RequestID != "" {
			entries := s.correlations[log.RequestCorrelationID]
			if entries == nil {
				entries = make(map[string]*ChannelLog)
				s.correlations[log.RequestCorrelationID] = entries
			}
			entries[log.RequestID] = log
		}
		if log.RequestID != "" {
			if !isTerminalStatus(log.Status) {
				s.inFlight[log.RequestID] = log
			} else {
				delete(s.inFlight, log.RequestID)
			}
		}
	}
	s.logs[metricsKey] = append(s.logs[metricsKey], log)
	if len(s.logs[metricsKey]) > maxChannelLogs {
		for _, evicted := range s.logs[metricsKey][:len(s.logs[metricsKey])-maxChannelLogs] {
			s.unindexCorrelation(evicted)
		}
		s.logs[metricsKey] = s.logs[metricsKey][len(s.logs[metricsKey])-maxChannelLogs:]
	}
}

// unindexCorrelation is called under the store lock.
func (s *ChannelLogStore) unindexCorrelation(entry *ChannelLog) {
	if entry == nil || entry.RequestCorrelationID == "" {
		return
	}
	entries := s.correlations[entry.RequestCorrelationID]
	if entries[entry.RequestID] != entry {
		return
	}
	delete(entries, entry.RequestID)
	if len(entries) == 0 {
		delete(s.correlations, entry.RequestCorrelationID)
	}
}

// Remove deletes entire buckets, including any evicted in-flight attempts.
func (s *ChannelLogStore) Remove(metricsKeys []string) {
	s.RemoveChannel(metricsKeys, "", "")
}

// RemoveChannel additionally deletes only the specified channel's rows from
// shared buckets. Drop their in-flight entries under the same lock as Complete.
func (s *ChannelLogStore) RemoveChannel(exclusiveKeys []string, channelUID, channelName string) {
	if len(exclusiveKeys) == 0 && channelUID == "" && channelName == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	exclusive := make(map[string]bool, len(exclusiveKeys))
	for _, key := range exclusiveKeys {
		if key != "" {
			exclusive[key] = true
		}
	}
	matches := func(log *ChannelLog) bool {
		if log == nil {
			return false
		}
		if channelUID != "" && log.ChannelUID != "" {
			return log.ChannelUID == channelUID
		}
		return channelName != "" && log.ChannelName == channelName
	}
	if channelUID != "" || channelName != "" {
		for key, rows := range s.logs {
			if exclusive[key] {
				continue
			}
			kept := rows[:0]
			for _, row := range rows {
				if matches(row) {
					s.unindexCorrelation(row)
				} else {
					kept = append(kept, row)
				}
			}
			clear(rows[len(kept):])
			s.logs[key] = kept
		}
	}
	for key := range exclusive {
		for _, row := range s.logs[key] {
			s.unindexCorrelation(row)
		}
		delete(s.logs, key)
	}
	for id, log := range s.inFlight {
		if exclusive[log.MetricsKey] || matches(log) {
			delete(s.inFlight, id)
		}
	}
}

func (s *ChannelLogStore) RenameChannel(oldName, newName string) {
	if oldName == "" || newName == "" || oldName == newName {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, entries := range s.logs {
		for _, logEntry := range entries {
			if logEntry != nil && logEntry.ChannelName == oldName {
				logEntry.ChannelName = newName
			}
		}
	}
}

// ClearAll 清除所有渠道日志，仅用于需要整体重置日志缓存的场景。
func (s *ChannelLogStore) ClearAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logs = make(map[string][]*ChannelLog)
	s.inFlight = make(map[string]*ChannelLog)
	s.correlations = make(map[string]map[string]*ChannelLog)
}

func (s *ChannelLogStore) Get(metricsKey string) []*ChannelLog {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return copyLogsNewestFirst(s.logs[metricsKey], maxChannelLogs)
}

// FinalizeCorrelation stamps retained attempts with the request-wide count.
func (s *ChannelLogStore) FinalizeCorrelation(correlationID string, expected, httpStatus, retries, channelRetries int, outcome RequestDeliveryOutcome) {
	if s == nil || correlationID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, log := range s.correlations[correlationID] {
		if log.AttemptSeq > 0 {
			log.RequestTerminal = true
			log.ExpectedAttemptCount = expected
			log.RequestFinalHTTPStatus = httpStatus
			log.RequestFinalOutcome = outcome
			log.RequestRetryCount = retries
			log.RequestChannelRetryCount = channelRetries
		}
	}
}

// GetByCorrelation returns all attempts of one logical request across channel buckets.
func (s *ChannelLogStore) GetByCorrelation(correlationID string) []*ChannelLog {
	if s == nil || correlationID == "" {
		return nil
	}
	s.mu.RLock()
	entries := s.correlations[correlationID]
	logs := make([]*ChannelLog, 0, len(entries))
	for _, entry := range entries {
		if entry != nil {
			copyEntry := *entry
			logs = append(logs, &copyEntry)
		}
	}
	s.mu.RUnlock()
	sort.SliceStable(logs, func(i, j int) bool {
		if logs[i].AttemptSeq != logs[j].AttemptSeq && (logs[i].AttemptSeq > 0 || logs[j].AttemptSeq > 0) {
			return logs[i].AttemptSeq < logs[j].AttemptSeq
		}
		return logs[i].StartTime.Before(logs[j].StartTime)
	})
	return logs
}

func (s *ChannelLogStore) GetMerged(metricsKeys []string) []*ChannelLog {
	return s.GetMergedFiltered(metricsKeys, nil)
}

func (s *ChannelLogStore) GetMergedFiltered(metricsKeys []string, includeLog func(*ChannelLog) bool) []*ChannelLog {
	if len(metricsKeys) == 0 {
		return nil
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	seen := make(map[string]struct{}, len(metricsKeys))
	merged := make([]*ChannelLog, 0)
	for _, metricsKey := range metricsKeys {
		if metricsKey == "" {
			continue
		}
		if _, exists := seen[metricsKey]; exists {
			continue
		}
		seen[metricsKey] = struct{}{}
		for _, logEntry := range s.logs[metricsKey] {
			if logEntry == nil {
				continue
			}
			if includeLog != nil && !includeLog(logEntry) {
				continue
			}
			logCopy := *logEntry
			merged = append(merged, &logCopy)
		}
	}
	if len(merged) == 0 {
		return nil
	}

	sort.SliceStable(merged, func(i, j int) bool {
		return merged[i].Timestamp.After(merged[j].Timestamp)
	})
	if len(merged) > maxChannelLogs {
		merged = merged[:maxChannelLogs]
	}
	return merged
}

func copyLogsNewestFirst(src []*ChannelLog, limit int) []*ChannelLog {
	if len(src) == 0 {
		return nil
	}
	if limit <= 0 || limit > len(src) {
		limit = len(src)
	}

	result := make([]*ChannelLog, 0, limit)
	for i := len(src) - 1; i >= 0 && len(result) < limit; i-- {
		if src[i] == nil {
			continue
		}
		logCopy := *src[i]
		result = append(result, &logCopy)
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

// UpdateStatus 描述 Update 的结果
type UpdateStatus int

const (
	UpdateFound UpdateStatus = iota
	UpdateMissingEvicted
	UpdateMissingDeleted
)

// Update applies lifecycle changes to an in-flight log, including one no longer
// visible in the ring. An evicted log is only reinserted by Complete.
func (s *ChannelLogStore) Update(metricsKey, requestID string, updateFn func(*ChannelLog)) (UpdateStatus, string) {
	return s.update(metricsKey, requestID, updateFn, false)
}

// Complete settles and, if necessary, restores an evicted in-flight log using
// the same lock as Remove/ClearAll. A deleted request cannot be restored.
func (s *ChannelLogStore) Complete(metricsKey, requestID string, updateFn func(*ChannelLog)) {
	s.update(metricsKey, requestID, updateFn, true)
}

func (s *ChannelLogStore) update(metricsKey, requestID string, updateFn func(*ChannelLog), restore bool) (UpdateStatus, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	log := s.inFlight[requestID]
	if log == nil {
		return UpdateMissingDeleted, ""
	}
	if log.MetricsKey != "" {
		metricsKey = log.MetricsKey
	}
	logs, ok := s.logs[metricsKey]
	if !ok {
		delete(s.inFlight, requestID)
		return UpdateMissingDeleted, ""
	}
	updateFn(log)
	terminal := isTerminalStatus(log.Status)
	if terminal {
		delete(s.inFlight, requestID)
	}
	for _, row := range logs {
		if row == log {
			return UpdateFound, metricsKey
		}
	}
	if terminal && restore {
		s.recordLocked(metricsKey, log)
	}
	return UpdateMissingEvicted, metricsKey
}
