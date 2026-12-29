package responses

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/errutil"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/logger"
	"github.com/BenedictKing/ccx/internal/middleware"
	"github.com/BenedictKing/ccx/internal/observability"
	"github.com/BenedictKing/ccx/internal/rawarchive"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/BenedictKing/ccx/internal/utils"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

const (
	responsesWebSocketWriteTimeout      = 15 * time.Second
	responsesWebSocketReadLimit         = 32 << 20
	responsesWebSocketV2BetaHeader      = "OpenAI-Beta"
	responsesWebSocketV2BetaHeaderValue = "responses_websockets=2026-02-06"
)

var responsesWebSocketUpgrader = websocket.Upgrader{
	CheckOrigin: func(*http.Request) bool { return true },
}

// WebSocketHandler 支持 Codex 原生 Responses WebSocket 协议。
// 对原生 Responses 上游使用 WebSocket v2 透传；其他上游保留 HTTP/SSE bridge。
func WebSocketHandler(
	envCfg *config.EnvConfig,
	cfgManager *config.ConfigManager,
	sessionManager *session.SessionManager,
	channelScheduler *scheduler.ChannelScheduler,
) gin.HandlerFunc {
	return WebSocketHandlerWithLogCollection(envCfg, cfgManager, sessionManager, channelScheduler, nil)
}

type websocketRequestSinkKey struct{}

func WebSocketHandlerWithLogCollection(envCfg *config.EnvConfig, cfgManager *config.ConfigManager, sessionManager *session.SessionManager, channelScheduler *scheduler.ChannelScheduler, collection *logger.RequestLogCollection) gin.HandlerFunc {
	limit := 0
	if envCfg != nil {
		limit = envCfg.FailedRequestBodyLimit
	}
	bridgeHandler := Handler(envCfg, cfgManager, sessionManager, channelScheduler)
	httpHandler := func(c *gin.Context) {
		sink, _ := c.Request.Context().Value(websocketRequestSinkKey{}).(*logger.FailedRequestLog)
		if sink == nil {
			bridgeHandler(c)
			return
		}
		common.WithRequestLog(func() *logger.FailedRequestLog { return sink }, limit, "responses", bridgeHandler)(c)
	}
	bridgeRouter := gin.New()
	bridgeRouter.POST("/v1/responses", httpHandler)
	bridgeRouter.POST("/:routePrefix/v1/responses", httpHandler)

	return gin.HandlerFunc(func(c *gin.Context) {
		if !isWebSocketUpgrade(c.Request) {
			c.Status(http.StatusMethodNotAllowed)
			return
		}
		middleware.ProxyAuthMiddleware(envCfg)(c)
		if c.IsAborted() {
			return
		}

		socket, err := responsesWebSocketUpgrader.Upgrade(c.Writer, c.Request, nil)
		if err != nil {
			return
		}
		conn := &archivedResponsesSocket{Conn: socket, collection: collection}
		defer errutil.IgnoreDeferred(conn.Close)
		conn.SetReadLimit(responsesWebSocketReadLimit)

		for {
			messageType, payload, err := conn.readMessage()
			if err != nil {
				if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
					closeWithWebSocketError(conn, http.StatusBadRequest, "websocket_read_error", err.Error())
				}
				return
			}
			if messageType != websocket.TextMessage {
				rejectResponsesWebSocketMessage(c, conn, limit, payload)
				return
			}
			if _, err := parseWebSocketResponseCreatePayload(payload); err != nil {
				common.CaptureFailedWebSocketFrame(conn.sink, limit, c, payload, http.StatusBadRequest, err, conn.archive.CorrelationID())
				_ = writeWebSocketError(conn, http.StatusBadRequest, "invalid_request", err.Error())
				continue
			}

			// 下游保持 Codex 原生 responses_websockets 协议；上游统一走 HTTP/SSE bridge，
			// 这样原生 Responses 渠道也能复用 518n-2 continuation folding。
			serveResponsesWebSocketBridgeLoop(c, conn, bridgeRouter, payload, limit)
			return
		}
	})
}

func rejectResponsesWebSocketMessage(c *gin.Context, conn *archivedResponsesSocket, limit int, payload []byte) {
	const message = "only text messages are supported"
	common.CaptureFailedWebSocketFrame(conn.sink, limit, c, payload, http.StatusBadRequest, errors.New(message), conn.archive.CorrelationID())
	closeWithWebSocketError(conn, http.StatusBadRequest, "invalid_message_type", message)
}

func isWebSocketUpgrade(r *http.Request) bool {
	return headerContainsToken(r.Header, "Connection", "upgrade") &&
		headerContainsToken(r.Header, "Upgrade", "websocket")
}

func headerContainsToken(header http.Header, key, token string) bool {
	for _, value := range header.Values(key) {
		for _, part := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

func parseWebSocketResponseCreatePayload(payload []byte) (map[string]interface{}, error) {
	var req map[string]interface{}
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("解析 response.create 失败: %w", err)
	}

	msgType, _ := req["type"].(string)
	if msgType != "response.create" {
		return nil, fmt.Errorf("不支持的 WebSocket 消息类型: %s", msgType)
	}
	return req, nil
}

func normalizeWebSocketResponseCreatePayload(payload []byte) ([]byte, bool, error) {
	req, err := parseWebSocketResponseCreatePayload(payload)
	if err != nil {
		return nil, false, err
	}
	warmup := req["generate"] == false

	delete(req, "type")
	delete(req, "client_metadata")
	delete(req, "generate")
	req["stream"] = true

	body, err := json.Marshal(req)
	if err != nil {
		return nil, false, fmt.Errorf("序列化 response.create 失败: %w", err)
	}
	return body, warmup, nil
}

func normalizeNativeWebSocketResponseCreatePayload(payload []byte) ([]byte, error) {
	req, err := parseWebSocketResponseCreatePayload(payload)
	if err != nil {
		return nil, err
	}
	req["stream"] = true

	body, err := utils.MarshalJSONNoEscape(req)
	if err != nil {
		return nil, fmt.Errorf("序列化 response.create 失败: %w", err)
	}
	return body, nil
}

func serveResponsesWebSocketBridgeLoop(
	c *gin.Context,
	conn *archivedResponsesSocket,
	bridgeRouter http.Handler,
	firstPayload []byte,
	limit int,
) {
	payload := firstPayload
	for {
		if payload == nil {
			messageType, nextPayload, err := conn.readMessage()
			if err != nil {
				if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
					closeWithWebSocketError(conn, http.StatusBadRequest, "websocket_read_error", err.Error())
				}
				return
			}
			if messageType != websocket.TextMessage {
				rejectResponsesWebSocketMessage(c, conn, limit, nextPayload)
				return
			}
			payload = nextPayload
		}

		original := payload
		requestBody, warmup, err := normalizeWebSocketResponseCreatePayload(payload)
		payload = nil
		if err != nil {
			common.CaptureFailedWebSocketFrame(conn.sink, limit, c, original, http.StatusBadRequest, err, conn.archive.CorrelationID())
			_ = writeWebSocketError(conn, http.StatusBadRequest, "invalid_request", err.Error())
			continue
		}
		if warmup {
			err := writeWebSocketWarmupResponse(conn)
			common.RecordWebSocketRequestFrame(conn.sink, limit, c, original, err, conn.archive.CorrelationID())
			if err != nil {
				return
			}
			continue
		}

		if conn.sink == nil {
			original = nil
		}
		if err := serveResponseCreateOverWebSocket(c, conn, bridgeRouter, requestBody, original); err != nil {
			if isWebSocketClosed(err) {
				return
			}
			_ = writeWebSocketError(conn, http.StatusInternalServerError, "stream_error", err.Error())
		}
	}
}

func serveResponseCreateOverWebSocket(
	parent *gin.Context,
	conn *archivedResponsesSocket,
	httpHandler http.Handler,
	requestBody, originalFrame []byte,
) error {
	ctx := parent.Request.Context()
	if conn.archive != nil {
		ctx = rawarchive.WithSession(observability.WithCorrelation(ctx, conn.archive.CorrelationID()), conn.archive)
	}
	if conn.sink != nil {
		ctx = context.WithValue(ctx, websocketRequestSinkKey{}, conn.sink)
	}
	if originalFrame != nil {
		ctx = common.WithFailedWebSocketBody(ctx, originalFrame)
	}
	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		parent.Request.URL.RequestURI(),
		bytes.NewReader(requestBody),
	)
	if err != nil {
		return err
	}
	copyWebSocketRequestHeaders(parent.Request.Header, req.Header)
	req.Header.Set("Content-Type", "application/json")
	req.ContentLength = int64(len(requestBody))

	writer := newResponsesWebSocketWriter(conn)
	httpHandler.ServeHTTP(writer, req)
	return writer.finish()
}

func copyWebSocketRequestHeaders(src http.Header, dst http.Header) {
	for key, values := range src {
		switch strings.ToLower(key) {
		case "connection", "upgrade", "sec-websocket-key", "sec-websocket-version", "sec-websocket-extensions", "sec-websocket-protocol":
			continue
		}
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

type responsesWebSocketWriter struct {
	conn        *archivedResponsesSocket
	header      http.Header
	status      int
	size        int
	written     bool
	writeErr    error
	mu          sync.Mutex
	sseBuffer   bytes.Buffer
	currentData strings.Builder
}

func newResponsesWebSocketWriter(conn *archivedResponsesSocket) *responsesWebSocketWriter {
	return &responsesWebSocketWriter{
		conn:   conn,
		header: make(http.Header),
		status: http.StatusOK,
		size:   -1,
	}
}

func (w *responsesWebSocketWriter) Header() http.Header {
	return w.header
}

func (w *responsesWebSocketWriter) WriteHeader(statusCode int) {
	if statusCode <= 0 {
		return
	}
	if w.Written() && w.status != statusCode {
		return
	}
	w.status = statusCode
	if statusCode >= http.StatusBadRequest {
		w.writeErr = writeWebSocketError(w.conn, statusCode, "upstream_error", http.StatusText(statusCode))
	}
}

func (w *responsesWebSocketWriter) WriteHeaderNow() {
	w.written = true
	if w.size < 0 {
		w.size = 0
	}
}

func (w *responsesWebSocketWriter) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.writeErr != nil {
		return 0, w.writeErr
	}
	w.WriteHeaderNow()
	w.size += len(data)
	if w.status >= http.StatusBadRequest {
		return len(data), nil
	}

	w.sseBuffer.Write(data)
	w.flushSSEFrames(false)
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	return len(data), nil
}

func (w *responsesWebSocketWriter) WriteString(s string) (int, error) {
	return w.Write([]byte(s))
}

func (w *responsesWebSocketWriter) Status() int {
	return w.status
}

func (w *responsesWebSocketWriter) Size() int {
	return w.size
}

func (w *responsesWebSocketWriter) Written() bool {
	return w.written
}

func (w *responsesWebSocketWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.WriteHeaderNow()
	w.flushSSEFrames(false)
}

func (w *responsesWebSocketWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return nil, nil, errors.New("websocket response writer does not support hijack")
}

func (w *responsesWebSocketWriter) CloseNotify() <-chan bool {
	ch := make(chan bool)
	return ch
}

func (w *responsesWebSocketWriter) Pusher() http.Pusher {
	return nil
}

func (w *responsesWebSocketWriter) finish() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.flushSSEFrames(true)
	return w.writeErr
}

func (w *responsesWebSocketWriter) flushSSEFrames(final bool) {
	for {
		line, ok := takeSSELine(&w.sseBuffer)
		if !ok {
			break
		}
		w.processSSELine(line)
		if w.writeErr != nil {
			return
		}
	}
	if final && w.sseBuffer.Len() > 0 {
		w.processSSELine(w.sseBuffer.String())
		w.sseBuffer.Reset()
	}
	if final && strings.TrimSpace(w.currentData.String()) != "" {
		w.sendCurrentData()
	}
}

func (w *responsesWebSocketWriter) processSSELine(line string) {
	line = strings.TrimRight(line, "\r")
	if line == "" {
		w.sendCurrentData()
		return
	}
	if strings.HasPrefix(line, ":") || strings.HasPrefix(line, "event:") {
		return
	}
	if !strings.HasPrefix(line, "data:") {
		return
	}

	data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
	if data == "" || data == "[DONE]" {
		return
	}
	if w.currentData.Len() > 0 {
		w.currentData.WriteByte('\n')
	}
	w.currentData.WriteString(data)
}

func (w *responsesWebSocketWriter) sendCurrentData() {
	data := strings.TrimSpace(w.currentData.String())
	w.currentData.Reset()
	if data == "" || w.writeErr != nil {
		return
	}

	_ = w.conn.SetWriteDeadline(time.Now().Add(responsesWebSocketWriteTimeout))
	w.writeErr = w.conn.WriteMessage(websocket.TextMessage, []byte(data))
}

func takeSSELine(buf *bytes.Buffer) (string, bool) {
	data := buf.Bytes()
	for i, b := range data {
		if b == '\n' {
			lineBytes := make([]byte, i)
			copy(lineBytes, data[:i])
			buf.Next(i + 1)
			return string(lineBytes), true
		}
	}
	return "", false
}

func writeWebSocketError(conn *archivedResponsesSocket, status int, code, message string) error {
	payload, err := json.Marshal(gin.H{
		"type":        "error",
		"status_code": status,
		"error": gin.H{
			"code":    code,
			"message": message,
		},
	})
	if err != nil {
		return err
	}
	_ = conn.SetWriteDeadline(time.Now().Add(responsesWebSocketWriteTimeout))
	return conn.WriteMessage(websocket.TextMessage, payload)
}

func writeWebSocketWarmupResponse(conn *archivedResponsesSocket) error {
	created := gin.H{
		"type": "response.created",
		"response": gin.H{
			"id":     "",
			"status": "in_progress",
			"output": []interface{}{},
		},
	}
	completed := gin.H{
		"type": "response.completed",
		"response": gin.H{
			"id":       "",
			"status":   "completed",
			"output":   []interface{}{},
			"end_turn": false,
			"usage": gin.H{
				"input_tokens":  0,
				"output_tokens": 0,
				"total_tokens":  0,
			},
		},
	}
	for _, event := range []gin.H{created, completed} {
		payload, err := json.Marshal(event)
		if err != nil {
			return err
		}
		_ = conn.SetWriteDeadline(time.Now().Add(responsesWebSocketWriteTimeout))
		if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
			return err
		}
	}
	return nil
}

func closeWithWebSocketError(conn *archivedResponsesSocket, status int, code, message string) {
	_ = writeWebSocketError(conn, status, code, message)
	closePayload := websocket.FormatCloseMessage(websocket.CloseUnsupportedData, message)
	_ = conn.WriteControl(websocket.CloseMessage, closePayload, time.Now().Add(responsesWebSocketWriteTimeout))
}

func isWebSocketClosed(err error) bool {
	return websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) ||
		errors.Is(err, net.ErrClosed)
}
