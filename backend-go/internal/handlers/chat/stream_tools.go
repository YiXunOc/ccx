package chat

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/gin-gonic/gin"
)

// feedRepetitionText 喂无限重复扫描器（开关关闭时跳过）。返回是否命中。
func feedRepetitionText(s *common.RepetitionLoopScanner, text string) bool {
	if s == nil || !config.RuntimeStreamRepetitionLoopEnabled() || text == "" {
		return false
	}
	s.Feed(text)
	return s.Found()
}

// chatFeedRepetitionFromChatChunk 从已解析的 OpenAI chat chunk 提取增量文本
// （choices[0].delta 的 content/reasoning_content）喂扫描器。返回是否命中。
// 不喂原始 JSON 行：id/created 等包装字段会破坏字节周期，掩盖真实重复。
func chatFeedRepetitionFromChatChunk(s *common.RepetitionLoopScanner, parsed map[string]interface{}) bool {
	if s == nil {
		return false
	}
	choices, ok := parsed["choices"].([]interface{})
	if !ok || len(choices) == 0 {
		return false
	}
	choice, ok := choices[0].(map[string]interface{})
	if !ok {
		return false
	}
	delta, ok := choice["delta"].(map[string]interface{})
	if !ok {
		return false
	}
	hit := false
	if text, _ := delta["content"].(string); text != "" {
		hit = feedRepetitionText(s, text) || hit
	}
	if text, _ := delta["reasoning_content"].(string); text != "" {
		hit = feedRepetitionText(s, text) || hit
	}
	return hit
}

// claudeDeltaRepetitionText 从 Claude SSE data 行提取可判重复的增量文本
// （content_block_delta 的 text_delta/thinking_delta），无文本返回 ok=false。
func claudeDeltaRepetitionText(line string) (string, bool) {
	if !strings.HasPrefix(line, "data: ") {
		return "", false
	}
	jsonData := strings.TrimPrefix(line, "data: ")
	if jsonData == "" || jsonData == "[DONE]" {
		return "", false
	}
	var event struct {
		Type  string `json:"type"`
		Delta *struct {
			Type     string `json:"type"`
			Text     string `json:"text"`
			Thinking string `json:"thinking"`
		} `json:"delta"`
	}
	if err := json.Unmarshal([]byte(jsonData), &event); err != nil || event.Delta == nil {
		return "", false
	}
	switch event.Delta.Type {
	case "text_delta":
		return event.Delta.Text, true
	case "thinking_delta":
		return event.Delta.Thinking, true
	}
	return "", false
}

// writeChatStreamAbortError 写出 chat 流式错误收尾（error chunk + [DONE]），
// 用于 post-commit 阶段中止流（无限重复检测命中时），避免客户端裸断连。
func writeChatStreamAbortError(c *gin.Context, flusher http.Flusher) {
	errChunk := map[string]interface{}{
		"error": map[string]interface{}{
			"message": "stream aborted: model stuck in repetition loop",
			"type":    "server_error",
			"code":    "stream_repetition_loop",
		},
	}
	chunkBytes, _ := json.Marshal(errChunk)
	_, _ = fmt.Fprintf(c.Writer, "data: %s\n\n", string(chunkBytes))
	_, _ = fmt.Fprintf(c.Writer, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}

// chatAbortRepetitionLoop 无限重复命中后的统一中止：写 chat 错误收尾并返回哨兵。
func chatAbortRepetitionLoop(c *gin.Context, flusher http.Flusher, progress *common.StreamProgressLogger, scanner *common.RepetitionLoopScanner) error {
	common.MarkStreamRepetitionLoop(c)
	common.RequestLogf(c, "[Chat-Stream-RepetitionLoop] 检测到模型无限重复输出（%s），中止当前流（Header 已发送，不换渠道；由调度层强制熔断该渠道模型）", scanner.Detail())
	writeChatStreamAbortError(c, flusher)
	progress.Finish("repetition")
	return common.ErrStreamRepetitionLoop
}

func chatStreamHasDataActivity(lines []string) bool {
	for _, line := range lines {
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		jsonData := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if jsonData != "" && jsonData != "[DONE]" {
			return true
		}
	}
	return false
}

// streamPassthrough 直接透传 SSE 流（用于 OpenAI 兼容上游）
func streamPassthrough(
	c *gin.Context,
	resp *http.Response,
	flusher http.Flusher,
	logBuffer *common.LimitedLogBuffer,
	loggingEnabled bool,
	prefetched []byte,
	timeouts common.StreamPreflightTimeouts,
	progress *common.StreamProgressLogger,
) (*types.Usage, error) {
	var totalUsage *types.Usage
	buf := make([]byte, 32*1024)
	var remainder string
	// writtenTail 记录已写给客户端的最后两个字节，用于 EOF 时判断最后一条事件是否
	// 已经有空行收尾（上游以 `data: X\n` 单换行结束时需要补一个空行才算派发）。
	var writtenTail string
	pending := prefetched
	inactivityTimeout := time.Duration(timeouts.InactivityTimeoutMs) * time.Millisecond
	lastActivity := time.Now()
	// 无限重复循环扫描：同一短语/段落无限复述时中止流并强制熔断该渠道模型。
	repetitionScanner := &common.RepetitionLoopScanner{}

	for {
		var chunk []byte
		var readErr error
		if len(pending) > 0 {
			chunk = pending
			pending = nil
		} else {
			remaining := inactivityTimeout - time.Since(lastActivity)
			if remaining <= 0 {
				progress.Finish("stalled")
				return nil, common.ErrStreamPostCommitStalled
			}
			n, err, timedOut := readChunkWithTimeout(resp, buf, remaining)
			if timedOut {
				progress.Finish("stalled")
				return nil, common.ErrStreamPostCommitStalled
			}
			readErr = err
			if n > 0 {
				chunk = buf[:n]
				lastActivity = time.Now()
			}
		}

		if len(chunk) > 0 {
			common.MarkStreamActivity(c)
			progress.AddBytes(len(chunk))
			progress.Tick()
			if loggingEnabled {
				_, _ = logBuffer.Write(chunk)
			}
			// 使用行缓冲机制避免跨 chunk 截断
			data := remainder + string(chunk)
			lines := strings.Split(data, "\n")
			remainder = lines[len(lines)-1]
			completeLines := lines[:len(lines)-1]

			// 尝试从完整行中提取 usage；同时喂无限重复扫描器
			for _, line := range completeLines {
				if !strings.HasPrefix(line, "data: ") {
					continue
				}
				jsonData := strings.TrimPrefix(line, "data: ")
				if jsonData == "[DONE]" {
					continue
				}
				var parsed map[string]interface{}
				if json.Unmarshal([]byte(jsonData), &parsed) == nil {
					traceToolDownstream(c, []byte(jsonData))
					if u, ok := parsed["usage"].(map[string]interface{}); ok {
						totalUsage = chatUsageFromOpenAI(u)
					} else if u, ok := parsed["usageMetadata"].(map[string]interface{}); ok {
						totalUsage = chatUsageFromGemini(u)
					}
					if chatFeedRepetitionFromChatChunk(repetitionScanner, parsed) {
						return nil, chatAbortRepetitionLoop(c, flusher, progress, repetitionScanner)
					}
				}
			}
			_, _ = c.Writer.Write(chunk)
			if flusher != nil {
				flusher.Flush()
			}
			writtenTail = lastBytes(data, 2)
		}
		if readErr != nil {
			flushCompletePassthroughRemainder(c, flusher, remainder, writtenTail)
			break
		}
	}

	progress.Finish("completed")
	return totalUsage, nil
}

// flushCompletePassthroughRemainder 在上游流结束时补齐最后一个 SSE 事件的终止空行。
// 尾行正文已随原始 chunk 原样透传给客户端，这里只补终止符；若重发正文，
// 客户端 SSE 解析器会把两份拼到同一行，产生尾部重复输出/JSON 损坏。
//
// writtenTail 是已写给客户端的最后两个字节（空串表示一个字节都没写过）：
//   - remainder 是完整 data 行（上游没给行尾换行）→ 补 "\n\n"
//   - remainder 为空但已有内容且未以空行收尾（上游只给了单个 "\n"）→ 补 "\n"
//   - 已经以空行收尾，或从未写过内容 → 不补
//
// 对已经终结的事件再补空行是 no-op，不会引入重复内容。
func flushCompletePassthroughRemainder(c *gin.Context, flusher http.Flusher, remainder string, writtenTail string) {
	if writtenTail == "" {
		// 从未写入任何内容：没有需要终结的事件
		return
	}

	terminator := ""
	trimmed := strings.TrimSpace(remainder)
	if trimmed != "" {
		if !strings.HasPrefix(trimmed, "data: ") {
			return
		}
		jsonData := strings.TrimPrefix(trimmed, "data: ")
		if jsonData != "[DONE]" && !json.Valid([]byte(jsonData)) {
			return
		}
		terminator = "\n\n"
	} else if strings.HasSuffix(writtenTail, "\n\n") {
		return
	} else {
		terminator = "\n"
	}

	_, _ = fmt.Fprint(c.Writer, terminator)
	if flusher != nil {
		flusher.Flush()
	}
}

// lastBytes 返回 s 的末尾 n 个字节（s 不足 n 字节时原样返回）。
func lastBytes(s string, n int) string {
	if n <= 0 || len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}

func readChunkWithTimeout(resp *http.Response, buf []byte, timeout time.Duration) (int, error, bool) {
	type timeoutReader interface {
		ReadWithTimeout(p []byte, timeout time.Duration) (int, error, bool)
	}
	if tr, ok := resp.Body.(timeoutReader); ok {
		return tr.ReadWithTimeout(buf, timeout)
	}
	n, err := resp.Body.Read(buf)
	return n, err, false
}

// streamClaudeToChat Claude 流式响应转换为 OpenAI Chat 格式
func streamClaudeToChat(
	c *gin.Context,
	resp *http.Response,
	flusher http.Flusher,
	model string,
	logBuffer *common.LimitedLogBuffer,
	loggingEnabled bool,
	prefetched []byte,
	timeouts common.StreamPreflightTimeouts,
	progress *common.StreamProgressLogger,
) (*types.Usage, error) {
	var totalUsage *types.Usage
	var doneSent bool
	buf := make([]byte, 32*1024)
	var remainder string
	pending := prefetched
	inactivityTimeout := time.Duration(timeouts.InactivityTimeoutMs) * time.Millisecond
	lastActivity := time.Now()
	// 无限重复循环扫描：同一短语/段落无限复述时中止流并强制熔断该渠道模型。
	repetitionScanner := &common.RepetitionLoopScanner{}

	for {
		var chunk []byte
		var readErr error
		if len(pending) > 0 {
			chunk = pending
			pending = nil
		} else {
			remaining := inactivityTimeout - time.Since(lastActivity)
			if remaining <= 0 {
				progress.Finish("stalled")
				return nil, common.ErrStreamPostCommitStalled
			}
			n, err, timedOut := readChunkWithTimeout(resp, buf, remaining)
			if timedOut {
				progress.Finish("stalled")
				return nil, common.ErrStreamPostCommitStalled
			}
			readErr = err
			if n > 0 {
				chunk = buf[:n]
				lastActivity = time.Now()
			}
		}

		if len(chunk) > 0 {
			common.MarkStreamActivity(c)
			progress.AddBytes(len(chunk))
			progress.Tick()
			if loggingEnabled {
				_, _ = logBuffer.Write(chunk)
			}
			data := remainder + string(chunk)
			lines := strings.Split(data, "\n")
			remainder = lines[len(lines)-1]
			lines = lines[:len(lines)-1]
			for _, line := range lines {
				if text, ok := claudeDeltaRepetitionText(line); ok && feedRepetitionText(repetitionScanner, text) {
					return nil, chatAbortRepetitionLoop(c, flusher, progress, repetitionScanner)
				}
				processClaudeChatStreamLine(c, flusher, model, line, &totalUsage, &doneSent)
			}
		}

		if readErr != nil {
			if remainder != "" {
				processClaudeChatStreamLine(c, flusher, model, remainder, &totalUsage, &doneSent)
			}
			break
		}
	}

	if !doneSent {
		_, _ = fmt.Fprintf(c.Writer, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}

	progress.Finish("completed")
	return totalUsage, nil
}

// flushResponsesSSEEvent 处理缓存的 Responses SSE data 行，生成对应的 Chat chunk。

// streamResponsesToChat 将 Responses SSE 流转换为 OpenAI Chat SSE 格式。
// 处理的 Responses 事件: response.output_text.delta, response.output_item.added,
// response.function_call_arguments.delta, response.completed 等。
func streamResponsesToChat(
	c *gin.Context,
	resp *http.Response,
	flusher http.Flusher,
	model string,
	logBuffer *common.LimitedLogBuffer,
	loggingEnabled bool,
	prefetched []byte,
	timeouts common.StreamPreflightTimeouts,
	progress *common.StreamProgressLogger,
) (*types.Usage, error) {
	var totalUsage *types.Usage
	var doneSent bool
	var roleSent bool
	buf := make([]byte, 32*1024)
	var remainder string
	pending := prefetched
	inactivityTimeout := time.Duration(timeouts.InactivityTimeoutMs) * time.Millisecond
	lastActivity := time.Now()
	chunkID := fmt.Sprintf("chatcmpl-resp-%d", time.Now().UnixNano())
	// output_index 包含非工具项，Chat index 则仅对工具连续编号。
	type toolState struct {
		index               int
		id, name, arguments string
		sent                int
		started             bool
	}
	var tools []*toolState
	byItem := map[string]*toolState{}
	byOutput := map[int]*toolState{}
	var currentEventType string
	updateTool := func(event, item map[string]interface{}, delta bool) error {
		itemID, _ := item["id"].(string)
		if itemID == "" {
			itemID, _ = event["item_id"].(string)
		}
		output, hasOutput := event["output_index"].(float64)
		state := byItem[itemID]
		if state == nil && hasOutput {
			state = byOutput[int(output)]
		}
		if state == nil {
			if itemID == "" && !hasOutput {
				return fmt.Errorf("responses tool event missing identity")
			}
			state = &toolState{index: len(tools)}
			tools = append(tools, state)
		}
		if itemID != "" {
			byItem[itemID] = state
		}
		if hasOutput {
			byOutput[int(output)] = state
		}
		if id, _ := item["call_id"].(string); id != "" {
			state.id = id
		}
		if name, _ := item["name"].(string); name != "" {
			state.name = name
		}
		if delta {
			part, _ := event["delta"].(string)
			state.arguments += part
		} else if args, ok := item["arguments"].(string); ok && args != "" {
			// 完成事件携带的是快照，不可重复追加已发送的参数。
			if !strings.HasPrefix(args, state.arguments[:state.sent]) {
				return fmt.Errorf("responses tool arguments conflict")
			}
			state.arguments = args
		}
		if strings.TrimSpace(state.name) == "" || state.id == "" {
			return nil
		}
		if state.started && state.sent == len(state.arguments) {
			return nil
		}
		function := map[string]interface{}{"arguments": state.arguments[state.sent:]}
		call := map[string]interface{}{"index": state.index, "function": function}
		if !state.started {
			call["id"] = state.id
			call["type"] = "function"
			function["name"] = state.name
		}
		writeChatSSEChunk(c, flusher, map[string]interface{}{
			"id": chunkID, "object": "chat.completion.chunk", "created": time.Now().Unix(), "model": model,
			"choices": []map[string]interface{}{{"index": 0, "delta": map[string]interface{}{"tool_calls": []map[string]interface{}{call}}, "finish_reason": nil}},
		})
		state.started = true
		state.sent = len(state.arguments)
		return nil
	}
	validateTools := func() error {
		for _, state := range tools {
			if !state.started {
				return fmt.Errorf("responses tool call missing name or call ID")
			}
		}
		return nil
	}
	// 无限重复循环扫描：同一短语/段落无限复述时中止流并强制熔断该渠道模型。
	repetitionScanner := &common.RepetitionLoopScanner{}

	for {
		var chunk []byte
		var readErr error
		if len(pending) > 0 {
			chunk = pending
			pending = nil
		} else {
			remaining := inactivityTimeout - time.Since(lastActivity)
			if remaining <= 0 {
				progress.Finish("stalled")
				return nil, common.ErrStreamPostCommitStalled
			}
			n, err, timedOut := readChunkWithTimeout(resp, buf, remaining)
			if timedOut {
				progress.Finish("stalled")
				return nil, common.ErrStreamPostCommitStalled
			}
			readErr = err
			if n > 0 {
				chunk = buf[:n]
				lastActivity = time.Now()
			}
		}

		if len(chunk) > 0 {
			common.MarkStreamActivity(c)
			progress.AddBytes(len(chunk))
			progress.Tick()
			if loggingEnabled {
				_, _ = logBuffer.Write(chunk)
			}
			data := remainder + string(chunk)
			lines := strings.Split(data, "\n")
			remainder = lines[len(lines)-1]
			lines = lines[:len(lines)-1]

			repetitionHit := false
			for _, line := range lines {
				if repetitionHit {
					break
				}
				// 记录 event: 行
				if strings.HasPrefix(line, "event: ") {
					currentEventType = strings.TrimSpace(strings.TrimPrefix(line, "event: "))
					continue
				}
				if !strings.HasPrefix(line, "data: ") {
					continue
				}
				jsonData := strings.TrimPrefix(line, "data: ")
				if jsonData == "[DONE]" {
					continue
				}

				var event map[string]interface{}
				if err := json.Unmarshal([]byte(jsonData), &event); err != nil {
					continue
				}

				// 从 data JSON 的 type 字段推断事件类型（兼容无 event: 行的格式）
				evtType := currentEventType
				if evtType == "" {
					evtType, _ = event["type"].(string)
				}
				currentEventType = ""
				traceToolUpstream(c, jsonData, evtType, strings.HasSuffix(line, "\r") || strings.HasSuffix(evtType, "\r"))

				switch evtType {
				case "response.output_text.delta":
					// 首次文本输出前发送 role delta
					if !roleSent {
						roleChunk := map[string]interface{}{
							"id":      chunkID,
							"object":  "chat.completion.chunk",
							"created": time.Now().Unix(),
							"model":   model,
							"choices": []map[string]interface{}{{
								"index":         0,
								"delta":         map[string]interface{}{"role": "assistant"},
								"finish_reason": nil,
							}},
						}
						writeChatSSEChunk(c, flusher, roleChunk)
						roleSent = true
					}
					text, _ := event["delta"].(string)
					if text == "" {
						continue
					}
					if feedRepetitionText(repetitionScanner, text) {
						repetitionHit = true
						break
					}
					chatChunk := map[string]interface{}{
						"id":      chunkID,
						"object":  "chat.completion.chunk",
						"created": time.Now().Unix(),
						"model":   model,
						"choices": []map[string]interface{}{{
							"index":         0,
							"delta":         map[string]interface{}{"content": text},
							"finish_reason": nil,
						}},
					}
					writeChatSSEChunk(c, flusher, chatChunk)

				case "response.output_item.added", "response.output_item.done":
					item, _ := event["item"].(map[string]interface{})
					if item["type"] != "function_call" {
						continue
					}
					if err := updateTool(event, item, false); err != nil {
						return totalUsage, err
					}

				case "response.function_call_arguments.delta", "response.function_call_arguments.done":
					if err := updateTool(event, event, evtType == "response.function_call_arguments.delta"); err != nil {
						return totalUsage, err
					}

				case "response.completed", "response.incomplete":
					if response, ok := event["response"].(map[string]interface{}); ok {
						output, _ := response["output"].([]interface{})
						for index, raw := range output {
							item, _ := raw.(map[string]interface{})
							if item["type"] == "function_call" {
								if err := updateTool(map[string]interface{}{"output_index": float64(index)}, item, false); err != nil {
									return totalUsage, err
								}
							}
						}
					}
					if err := validateTools(); err != nil {
						return totalUsage, err
					}
					// Official Responses usage is nested under response in the terminal event.
					if response, ok := event["response"].(map[string]interface{}); ok {
						if usage, ok := response["usage"].(map[string]interface{}); ok {
							totalUsage = chatUsageFromResponses(usage)
						}
					}
					if totalUsage == nil {
						if usage, ok := event["usage"].(map[string]interface{}); ok {
							totalUsage = chatUsageFromResponses(usage)
						}
					}
					// 最终 chunk: 设置 finish_reason
					finishReason := "stop"
					if len(tools) > 0 {
						finishReason = "tool_calls"
					}
					if evtType == "response.incomplete" {
						finishReason = "length"
					}
					// 检查 incomplete 状态
					if respObj, ok := event["response"].(map[string]interface{}); ok {
						if status, _ := respObj["status"].(string); status == "incomplete" {
							finishReason = "length"
						}
					}
					finalChunk := map[string]interface{}{
						"id":      chunkID,
						"object":  "chat.completion.chunk",
						"created": time.Now().Unix(),
						"model":   model,
						"choices": []map[string]interface{}{{
							"index":         0,
							"delta":         map[string]interface{}{},
							"finish_reason": finishReason,
						}},
					}
					writeChatSSEChunk(c, flusher, finalChunk)
					if totalUsage != nil && chatStreamUsageRequested(c) {
						writeChatSSEChunk(c, flusher, map[string]interface{}{
							"id": chunkID, "object": "chat.completion.chunk", "created": time.Now().Unix(), "model": model,
							"choices": []interface{}{}, "usage": chatWireUsage(totalUsage),
						})
					}
					// 发送 [DONE]
					_, _ = fmt.Fprintf(c.Writer, "data: [DONE]\n\n")
					if flusher != nil {
						flusher.Flush()
					}
					doneSent = true
				}
			}
			if repetitionHit {
				return nil, chatAbortRepetitionLoop(c, flusher, progress, repetitionScanner)
			}
		}

		if readErr != nil {
			break
		}
	}

	if err := validateTools(); err != nil {
		return totalUsage, err
	}
	if !doneSent {
		_, _ = fmt.Fprintf(c.Writer, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}

	progress.Finish("completed")
	return totalUsage, nil
}

// writeChatSSEChunk 将 Chat chunk 写为 SSE 格式并 flush。
func writeChatSSEChunk(c *gin.Context, flusher http.Flusher, chunk map[string]interface{}) {
	chunkBytes, _ := json.Marshal(chunk)
	traceToolDownstream(c, chunkBytes)
	_, _ = fmt.Fprintf(c.Writer, "data: %s\n\n", string(chunkBytes))
	if flusher != nil {
		flusher.Flush()
	}
}

func processClaudeChatStreamLine(c *gin.Context, flusher http.Flusher, model string, line string, totalUsage **types.Usage, doneSent *bool) {
	if !strings.HasPrefix(line, "data: ") {
		return
	}
	jsonData := strings.TrimPrefix(line, "data: ")
	if jsonData == "[DONE]" {
		_, _ = fmt.Fprintf(c.Writer, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		*doneSent = true
		return
	}

	var event map[string]interface{}
	if err := json.Unmarshal([]byte(jsonData), &event); err != nil {
		return
	}

	eventType, _ := event["type"].(string)
	switch eventType {
	case "content_block_delta":
		delta, ok := event["delta"].(map[string]interface{})
		if !ok {
			return
		}
		deltaType, _ := delta["type"].(string)
		switch deltaType {
		case "thinking_delta":
			thinking, _ := delta["thinking"].(string)
			if thinking == "" {
				return
			}
			chatChunk := map[string]interface{}{
				"id":      "chatcmpl-claude",
				"object":  "chat.completion.chunk",
				"created": time.Now().Unix(),
				"model":   model,
				"choices": []map[string]interface{}{{
					"index": 0,
					"delta": map[string]interface{}{
						"reasoning_content": thinking,
					},
					"finish_reason": nil,
				}},
			}
			chunkBytes, _ := json.Marshal(chatChunk)
			_, _ = fmt.Fprintf(c.Writer, "data: %s\n\n", string(chunkBytes))
			if flusher != nil {
				flusher.Flush()
			}
		case "text_delta":
			text, _ := delta["text"].(string)
			chatChunk := map[string]interface{}{
				"id":      "chatcmpl-claude",
				"object":  "chat.completion.chunk",
				"created": time.Now().Unix(),
				"model":   model,
				"choices": []map[string]interface{}{{
					"index": 0,
					"delta": map[string]interface{}{
						"content": text,
					},
					"finish_reason": nil,
				}},
			}
			chunkBytes, _ := json.Marshal(chatChunk)
			_, _ = fmt.Fprintf(c.Writer, "data: %s\n\n", string(chunkBytes))
			if flusher != nil {
				flusher.Flush()
			}
		}
	case "message_delta":
		stopChunk := map[string]interface{}{
			"id":      "chatcmpl-claude",
			"object":  "chat.completion.chunk",
			"created": time.Now().Unix(),
			"model":   model,
			"choices": []map[string]interface{}{{
				"index":         0,
				"delta":         map[string]interface{}{},
				"finish_reason": "stop",
			}},
		}
		if usage, ok := event["usage"].(map[string]interface{}); ok {
			final := chatUsageFromClaude(usage)
			if *totalUsage != nil {
				if _, has := usage["input_tokens"]; !has {
					final.InputTokens = (*totalUsage).InputTokens
				}
				if _, has := usage["cache_read_input_tokens"]; !has {
					final.CacheReadInputTokens = (*totalUsage).CacheReadInputTokens
				}
				if _, has := usage["cache_creation_input_tokens"]; !has {
					final.CacheCreationInputTokens = (*totalUsage).CacheCreationInputTokens
				}
			}
			*totalUsage = final
			stopChunk["usage"] = chatWireUsage(final)
		}
		chunkBytes, _ := json.Marshal(stopChunk)
		_, _ = fmt.Fprintf(c.Writer, "data: %s\n\n", string(chunkBytes))
		if flusher != nil {
			flusher.Flush()
		}
	case "message_start":
		if msg, ok := event["message"].(map[string]interface{}); ok {
			if usage, ok := msg["usage"].(map[string]interface{}); ok {
				*totalUsage = chatUsageFromClaude(usage)
			}
		}
	}
}

// chatErrorResponse 返回 OpenAI 格式的错误响应
func chatErrorResponse(c *gin.Context, statusCode int, message string, code string) {
	c.JSON(statusCode, gin.H{
		"error": gin.H{
			"message": message,
			"type":    "server_error",
			"code":    code,
		},
	})
}

// handleAllChannelsFailed 处理所有渠道失败的情况
func handleAllChannelsFailed(c *gin.Context, failoverErr *common.FailoverError, lastError error) {
	if failoverErr == nil && common.RespondContextCapacityError(c, lastError, "Chat") {
		return
	}
	if failoverErr != nil {
		c.Data(failoverErr.Status, "application/json", failoverErr.Body)
		return
	}

	errMsg := "All channels failed"
	if lastError != nil {
		errMsg = lastError.Error()
	}

	chatErrorResponse(c, 503, errMsg, "service_unavailable")
}

// handleAllKeysFailed 处理所有 Key 失败的情况
func handleAllKeysFailed(c *gin.Context, failoverErr *common.FailoverError, lastError error) {
	common.MarkFailedRequestExhausted(c, failoverErr, lastError)
	if failoverErr == nil && common.RespondContextCapacityError(c, lastError, "Chat") {
		return
	}
	if failoverErr != nil {
		c.Data(failoverErr.Status, "application/json", failoverErr.Body)
		return
	}

	errMsg := "All API keys failed"
	if lastError != nil {
		errMsg = lastError.Error()
	}

	chatErrorResponse(c, 503, errMsg, "service_unavailable")
}

// injectGeminiThoughtSignatures 为 Gemini 上游注入 thought_signature
// Gemini 3 模型要求 assistant message 中每个 step 的第一个 tool_call 必须包含 thought_signature，
// 否则返回 400。对于没有 thought_signature 的 tool_calls，注入 dummy 值跳过验证。
// 参考: https://ai.google.dev/gemini-api/docs/thought-signatures
func injectGeminiThoughtSignatures(body []byte) []byte {
	var reqMap map[string]interface{}
	if err := json.Unmarshal(body, &reqMap); err != nil {
		return body
	}

	messages, ok := reqMap["messages"].([]interface{})
	if !ok {
		return body
	}

	modified := false
	for _, msg := range messages {
		msgMap, ok := msg.(map[string]interface{})
		if !ok {
			continue
		}

		role, _ := msgMap["role"].(string)
		if role != "assistant" {
			continue
		}

		toolCalls, ok := msgMap["tool_calls"].([]interface{})
		if !ok || len(toolCalls) == 0 {
			continue
		}

		// 只需要为第一个 tool_call 注入（parallel FC 只有第一个需要 signature）
		firstTC, ok := toolCalls[0].(map[string]interface{})
		if !ok {
			continue
		}

		// 检查是否已有 extra_content.google.thought_signature
		if hasThoughtSignature(firstTC) {
			continue
		}

		// 注入 dummy thought_signature，保留已有的 extra_content 字段
		extraContent, ok := firstTC["extra_content"].(map[string]interface{})
		if !ok {
			extraContent = map[string]interface{}{}
		}
		google, ok := extraContent["google"].(map[string]interface{})
		if !ok {
			google = map[string]interface{}{}
		}
		google["thought_signature"] = types.DummyThoughtSignature
		extraContent["google"] = google
		firstTC["extra_content"] = extraContent
		modified = true
	}

	if !modified {
		return body
	}

	result, err := json.Marshal(reqMap)
	if err != nil {
		return body
	}
	return result
}

// hasThoughtSignature 检查 tool_call 是否已包含 thought_signature
func hasThoughtSignature(toolCall map[string]interface{}) bool {
	extraContent, ok := toolCall["extra_content"].(map[string]interface{})
	if !ok {
		return false
	}
	google, ok := extraContent["google"].(map[string]interface{})
	if !ok {
		return false
	}
	sig, ok := google["thought_signature"].(string)
	return ok && sig != ""
}
