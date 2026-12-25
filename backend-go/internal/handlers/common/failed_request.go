package common

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/BenedictKing/ccx/internal/logger"
	"github.com/BenedictKing/ccx/internal/middleware"
	"github.com/BenedictKing/ccx/internal/observability"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
)

const (
	failedRequestKey      = "ccx.failed_request"
	failedTerminalKey     = "ccx.failed_request_terminal"
	failedStreamDetailKey = "ccx.failed_stream_detail"
	failedAttemptLimit    = 32
	failedDetailLimit     = 256 << 10
)

type failedRequest struct {
	sink                      *logger.FailedRequestLog
	limit                     int
	mu                        sync.Mutex
	done                      bool
	seq, omitted, detailBytes int
	hadEmpty                  bool
	reserved                  int
	body                      []byte
	secrets                   []string
	ingress                   failedIngress
	attempts                  []failedAttempt
}

type failedIngress struct {
	Method             string          `json:"method"`
	Path               string          `json:"path"`
	Protocol           string          `json:"protocol"`
	Transport          string          `json:"transport"`
	ContentType        string          `json:"content_type,omitempty"`
	ContentEncoding    string          `json:"content_encoding,omitempty"`
	DeclaredLength     int64           `json:"declared_length"`
	BodyBytes          int             `json:"body_bytes"`
	CaptureStatus      string          `json:"body_capture_status"`
	Model              string          `json:"requested_model,omitempty"`
	PreviousResponseID string          `json:"previous_response_id,omitempty"`
	SessionID          string          `json:"session_id,omitempty"`
	Round              int             `json:"round,omitempty"`
	Body               json.RawMessage `json:"body,omitempty"`
}

type failedAttempt struct {
	ProtocolError   *failedProtocolError   `json:"protocol_error,omitempty"`
	Sequence        int                    `json:"sequence"`
	ID              string                 `json:"attempt_id"`
	TraceUID        string                 `json:"trace_uid,omitempty"`
	ChannelUID      string                 `json:"channel_uid,omitempty"`
	Protocol        string                 `json:"execution_protocol,omitempty"`
	Model           string                 `json:"actual_model,omitempty"`
	KeyMask         string                 `json:"key_mask,omitempty"`
	Kind            string                 `json:"kind"`
	Status          int                    `json:"upstream_status,omitempty"`
	DurationMS      int64                  `json:"duration_ms"`
	Error           []failedCause          `json:"error_chain,omitempty"`
	ErrorBody       json.RawMessage        `json:"upstream_error_body,omitempty"`
	ErrorBodyBytes  int                    `json:"upstream_error_body_bytes,omitempty"`
	ErrorBodyStatus string                 `json:"upstream_error_body_capture_status,omitempty"`
	Stream          *observability.Summary `json:"stream,omitempty"`
	Diagnostic      string                 `json:"diagnostic,omitempty"`
}

type failedProtocolError struct {
	Event   string `json:"event,omitempty"`
	Type    string `json:"type,omitempty"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

type failedCause struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

type failedTerminal struct {
	Kind         string        `json:"kind"`
	Status       int           `json:"downstream_status"`
	Committed    bool          `json:"downstream_committed"`
	WrittenBytes int           `json:"downstream_write_bytes"`
	Causes       []failedCause `json:"error_chain,omitempty"`
	Stack        string        `json:"stack,omitempty"`
}

type failedRecord struct {
	Version         int             `json:"schema_version"`
	Time            time.Time       `json:"time"`
	Correlation     string          `json:"correlation_id"`
	Outcome         string          `json:"outcome"`
	Request         failedIngress   `json:"request"`
	Attempts        []failedAttempt `json:"attempts"`
	AttemptsOmitted int             `json:"attempts_omitted,omitempty"`
	Final           failedTerminal  `json:"final"`
}

type failedWSBodyKey struct{}

type failedStreamTerminal struct {
	kind  string
	cause error
}

const failedStreamTerminalKey = "ccx.failed_stream_terminal"

// MarkDiagnosticSyntheticTerminal records a locally generated SSE failure.
func MarkDiagnosticSyntheticTerminal(c *gin.Context) {
	if failedRequestFromGin(c) != nil {
		PayloadObserver(c).MarkSyntheticTerminal()
	}
}

func HasFailedRequestLog(c *gin.Context) bool { return failedRequestFromGin(c) != nil }

func getFailedStreamTerminal(c *gin.Context) failedStreamTerminal {
	v, _ := c.Get(failedStreamTerminalKey)
	terminal, _ := v.(failedStreamTerminal)
	return terminal
}

// SetFailedStreamTerminal records a diagnostic-only outcome without changing the handler result.
func SetFailedStreamTerminal(c *gin.Context, kind string, cause error) {
	if failedRequestFromGin(c) != nil {
		c.Set(failedStreamTerminalKey, failedStreamTerminal{kind, cause})
	}
}

// WithFailedWebSocketBody passes the original frame to the synchronous HTTP bridge.
func WithFailedWebSocketBody(ctx context.Context, body []byte) context.Context {
	return context.WithValue(ctx, failedWSBodyKey{}, body)
}

func WithFailedRequestLog(sink *logger.FailedRequestLog, limit int, protocol string, next gin.HandlerFunc) gin.HandlerFunc {
	if sink == nil {
		return next
	}
	return func(c *gin.Context) {
		r := newFailedRequest(sink, limit, protocol, c.Request)
		c.Set(failedRequestKey, r)
		correlation := EnsureRequestCorrelation(c)
		defer func() {
			if value := recover(); value != nil {
				if middleware.GetProxyKeyMask(c) != "" || r.ingress.CaptureStatus != "not_read" {
					panicErr, _ := value.(error)
					if errors.Is(panicErr, syscall.EPIPE) || errors.Is(panicErr, syscall.ECONNRESET) || errors.Is(panicErr, http.ErrAbortHandler) {
						r.discard()
					} else {
						terminal := failedTerminal{Kind: "panic", Causes: r.causes(fmt.Errorf("panic (%T): %v", value, value), ""), Stack: string(debug.Stack())}
						if !c.Writer.Written() && r.ingress.Transport == "http" {
							terminal.Status = http.StatusInternalServerError
						}
						r.finish(c, correlation, terminal)
					}
				}
				panic(value) // Preserve Gin's existing recovery and response behavior.
			}
			if middleware.GetProxyKeyMask(c) == "" && r.ingress.CaptureStatus == "not_read" {
				return
			}
			term, _ := c.Get(failedTerminalKey)
			terminal, _ := term.(failedTerminal)
			r.finish(c, correlation, terminal)
		}()
		next(c)
	}
}

func newFailedRequest(sink *logger.FailedRequestLog, limit int, protocol string, req *http.Request) *failedRequest {
	if limit <= 0 {
		limit = 8 << 20
	}
	r := &failedRequest{sink: sink, limit: limit, ingress: failedIngress{
		Method: req.Method, Path: req.URL.Path, Protocol: protocol, Transport: "http", CaptureStatus: "not_read",
		ContentType: req.Header.Get("Content-Type"), ContentEncoding: req.Header.Get("Content-Encoding"), DeclaredLength: req.ContentLength,
	}}
	for _, name := range []string{"Authorization", "X-Api-Key", "X-Goog-Api-Key", "Cookie", "Sec-WebSocket-Protocol"} {
		for _, value := range req.Header.Values(name) {
			if value != "" {
				r.secrets = append(r.secrets, value)
			}
			if _, token, ok := strings.Cut(value, " "); ok && name == "Authorization" && token != "" {
				r.secrets = append(r.secrets, token)
			}
		}
	}
	for key, values := range req.URL.Query() {
		if diagnosticSensitiveField(key) {
			r.secrets = append(r.secrets, values...)
		}
	}
	return r
}

func CaptureFailedWebSocketFrame(sink *logger.FailedRequestLog, limit int, c *gin.Context, body []byte, status int, err error) {
	if sink == nil {
		return
	}
	r := newFailedRequest(sink, limit, "responses", c.Request)
	r.ingress.Transport = "websocket"
	r.ingress.ContentType = "application/json"
	r.ingress.DeclaredLength = int64(len(body))
	r.snapshot(body, "captured")
	r.finish(c, observability.NewCorrelationID(), failedTerminal{Kind: "invalid_websocket_frame", Status: status, Causes: r.causes(err, "")})
}

func failedRequestFromGin(c *gin.Context) *failedRequest {
	v, _ := c.Get(failedRequestKey)
	r, _ := v.(*failedRequest)
	return r
}

func (r *failedRequest) snapshot(body []byte, status string) {
	r.ingress.BodyBytes = len(body)
	r.ingress.CaptureStatus = status
	if strings.HasPrefix(strings.ToLower(r.ingress.ContentType), "multipart/") {
		r.ingress.CaptureStatus = "multipart_omitted"
		return
	}
	if status != "captured" {
		return
	}
	switch {
	case len(body) == 0:
		r.ingress.CaptureStatus = "empty"
	case len(body) > r.limit:
		r.ingress.CaptureStatus = "over_limit"
	case !r.sink.ReserveSnapshot(len(body)):
		r.ingress.CaptureStatus = "snapshot_budget"
	default:
		r.body = bytes.Clone(body)
		r.reserved = len(body)
	}
}

func captureFailedRequestBody(c *gin.Context, body []byte, kind string, err error) {
	r := failedRequestFromGin(c)
	if r == nil {
		return
	}
	if original, ok := c.Request.Context().Value(failedWSBodyKey{}).([]byte); ok {
		r.ingress.Transport = "websocket"
		r.ingress.DeclaredLength = int64(len(original))
		r.snapshot(original, "captured")
	} else {
		r.snapshot(body, kind)
	}
	if err != nil {
		MarkFailedRequestTerminal(c, kind, err)
	}
}

// MarkFailedRequestTerminal preserves the original cause before a handler writes its public response.
func MarkFailedRequestTerminal(c *gin.Context, kind string, err error) {
	r := failedRequestFromGin(c)
	if r == nil {
		return
	}
	c.Set(failedTerminalKey, failedTerminal{Kind: kind, Causes: r.causes(err, "")})
}

func MarkFailedRequestExhausted(c *gin.Context, upstream *FailoverError, err error) {
	r := failedRequestFromGin(c)
	if r == nil {
		return
	}
	kind := "routing_exhausted"
	r.mu.Lock()
	hadOutbound := r.seq > 0
	r.mu.Unlock()
	if upstream != nil || hadOutbound {
		kind = "upstream_exhausted"
	}
	MarkFailedRequestTerminal(c, kind, err)
}

func SetFailedStreamDetail(c *gin.Context, detail string) {
	if failedRequestFromGin(c) != nil {
		c.Set(failedStreamDetailKey, detail)
	}
}

func startFailedAttempt(c *gin.Context, ctx observability.Context) failedAttempt {
	r := failedRequestFromGin(c)
	if r == nil {
		return failedAttempt{}
	}
	r.mu.Lock()
	r.seq++
	seq := r.seq
	r.mu.Unlock()
	c.Set(failedStreamDetailKey, "")
	c.Set(failedStreamTerminalKey, failedStreamTerminal{})
	return failedAttempt{Sequence: seq, ID: ctx.AttemptID, TraceUID: ctx.TraceUID, ChannelUID: ctx.ChannelUID, Protocol: ctx.ExecutionProtocol, Model: ctx.Model, KeyMask: ctx.KeyMask}
}

func finishFailedAttempt(c *gin.Context, a failedAttempt, kind string, status int, start time.Time, err error, body []byte, o *observability.Observer, secret string) {
	r := failedRequestFromGin(c)
	if r == nil || a.Sequence == 0 {
		return
	}
	a.Kind, a.Status, a.DurationMS = kind, status, time.Since(start).Milliseconds()
	a.Model = r.clean(a.Model, secret)
	a.Error = r.causes(err, secret)
	var protocolErr *UpstreamStreamFailureError
	if errors.As(err, &protocolErr) {
		a.ProtocolError = &failedProtocolError{r.clean(protocolErr.Event, secret), r.clean(protocolErr.Type, secret), r.clean(protocolErr.Code, secret), r.clean(protocolErr.Message, secret)}
	}
	a.Diagnostic = r.clean(c.GetString(failedStreamDetailKey), secret)
	if len(body) > 0 {
		a.ErrorBodyBytes = len(body)
		if len(body) > failedDetailLimit {
			a.ErrorBodyStatus = "over_limit"
		} else {
			a.ErrorBody, a.ErrorBodyStatus = r.cleanJSON(body, secret)
		}
	}
	if o != nil {
		summary := o.Snapshot()
		// Association is recorded explicitly; the observer's writer can be a racing branch buffer.
		summary.Context = observability.Context{}
		if w, ok := c.Writer.(*racingBranchWriter); ok {
			w.mu.Lock()
			if !w.committed || w.discarded {
				summary.HeaderCommitted = false
				summary.ClientWriteBytes = 0
			}
			w.mu.Unlock()
		}
		// Downstream provider event names are untrusted. The aggregate never retains their raw keys.
		summary.DownstreamEventCounts = nil
		a.Stream = &summary
	}
	size := len(a.ErrorBody) + len(a.Diagnostic) + 1024
	for _, cause := range a.Error {
		size += len(cause.Message)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return
	}
	if kind == "empty_stream" {
		r.hadEmpty = true
	}
	if len(r.attempts) >= failedAttemptLimit || r.detailBytes+size > 2<<20 || !r.sink.ReserveSnapshot(size) {
		r.omitted++
		return
	}
	r.attempts = append(r.attempts, a)
	r.detailBytes += size
}

func failedAttemptKind(err error, committed bool) string {
	switch {
	case errors.Is(err, ErrEmptyStreamResponse):
		return "empty_stream"
	case errors.Is(err, ErrEmptyNonStreamResponse):
		return "empty_response"
	case errors.Is(err, ErrStreamFirstContentTimeout):
		return "first_content_timeout"
	case errors.Is(err, ErrStreamPostCommitStalled), errors.Is(err, ErrStreamStalled):
		return "stream_stalled"
	case errors.Is(err, ErrStreamPostCommitIncomplete):
		return "stream_incomplete"
	case errors.Is(err, ErrUpstreamStreamFailure):
		return "upstream_stream_failed"
	case errors.Is(err, ErrStreamReadFailure):
		return "stream_read_error"
	case errors.Is(err, ErrStreamOutputLimit):
		return "output_limit"
	case errors.Is(err, ErrInvalidResponseBody):
		return "invalid_upstream_response"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case committed:
		return "post_commit_error"
	default:
		return "upstream_error"
	}
}

func (r *failedRequest) discard() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return
	}
	r.done = true
	r.sink.ReleaseSnapshot(r.reserved + r.detailBytes)
}

func (r *failedRequest) finish(c *gin.Context, id string, terminal failedTerminal) {
	r.mu.Lock()
	if r.done {
		r.mu.Unlock()
		return
	}
	r.done = true
	attempts := r.attempts
	omitted, detailBytes, hadEmpty := r.omitted, r.detailBytes, r.hadEmpty
	r.mu.Unlock()
	release := func() { r.sink.ReleaseSnapshot(r.reserved + detailBytes) }
	if terminal.Status == 0 {
		terminal.Status = c.Writer.Status()
		terminal.Committed = c.Writer.Written()
		terminal.WrittenBytes = max(c.Writer.Size(), 0)
	}
	if terminal.Kind != "panic" && errors.Is(c.Request.Context().Err(), context.Canceled) {
		release()
		return
	}
	if terminal.Status >= 400 && terminal.Kind == "" {
		terminal.Kind = "http_error"
		if terminal.Status < 500 {
			terminal.Kind = "request_rejected"
		}
	}

	outcome := "failed"
	if terminal.Kind == "" {
		if !hadEmpty {
			release()
			return
		}
		outcome = "recovered"
		terminal.Kind = "success"
		r.sink.ReleaseSnapshot(r.reserved)
		r.reserved = 0
		r.body = nil
		r.ingress.CaptureStatus = "recovered_omitted"
		for i := range attempts {
			attempts[i].Error = nil
			attempts[i].ProtocolError = nil
			attempts[i].ErrorBody = nil
			attempts[i].ErrorBodyStatus = ""
			attempts[i].Diagnostic = ""
		}
	}
	sessionID, round, _, _ := RequestConversationContextFromGin(c)
	if sessionID != "" {
		r.ingress.SessionID = scheduler.MaskUserIDForLog(r.clean(sessionID, ""))
	}
	r.ingress.Round = round
	slices.SortFunc(attempts, func(a, b failedAttempt) int { return a.Sequence - b.Sequence })
	record := failedRecord{Version: 1, Time: time.Now().UTC(), Correlation: id, Outcome: outcome, Request: r.ingress, Attempts: attempts, AttemptsOmitted: omitted, Final: terminal}
	size := len(r.body) + detailBytes + len(terminal.Stack) + 4096
	for _, cause := range terminal.Causes {
		size += len(cause.Message)
	}
	if !r.sink.Enqueue(size, func() any {
		record.Request.Path = r.clean(record.Request.Path, "")
		record.Request.ContentType = r.clean(record.Request.ContentType, "")
		record.Request.ContentEncoding = r.clean(record.Request.ContentEncoding, "")
		record.Final.Stack = r.clean(record.Final.Stack, "")
		if len(r.body) > 0 {
			record.Request.Body, record.Request.CaptureStatus = r.cleanJSON(r.body, "")
			if len(record.Request.Body) > 0 {
				var meta struct {
					Model    string `json:"model"`
					Previous string `json:"previous_response_id"`
				}
				if json.Unmarshal(record.Request.Body, &meta) == nil {
					record.Request.Model = meta.Model
					record.Request.PreviousResponseID = meta.Previous
				}
			}
		}
		return record
	}, release) {
		release()
	}
}

func (r *failedRequest) clean(s, extra string) string {
	s = diagnosticCredentialPattern.ReplaceAllString(s, "[redacted]")
	for _, secret := range r.secrets {
		s = replaceDiagnosticSecret(s, secret)
	}
	s = replaceDiagnosticSecret(s, extra)
	return MaskForLog(s)
}

func replaceDiagnosticSecret(s, secret string) string {
	if secret == "" {
		return s
	}
	s = strings.ReplaceAll(s, secret, "[redacted]")
	if encoded := url.QueryEscape(secret); encoded != secret {
		s = strings.ReplaceAll(s, encoded, "[redacted]")
	}
	return s
}

func (r *failedRequest) causes(err error, extra string) []failedCause {
	var out []failedCause
	var visit func(error)
	visit = func(e error) {
		if e == nil || len(out) >= 16 {
			return
		}
		msg := e.Error()
		if len(msg) > failedDetailLimit {
			msg = "[omitted: error message over limit]"
		}
		out = append(out, failedCause{fmt.Sprintf("%T", e), r.clean(msg, extra)})
		if multi, ok := e.(interface{ Unwrap() []error }); ok {
			for _, inner := range multi.Unwrap() {
				visit(inner)
			}
		} else {
			visit(errors.Unwrap(e))
		}
	}
	visit(err)
	return out
}
