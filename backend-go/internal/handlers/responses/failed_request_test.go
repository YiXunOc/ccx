package responses

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/logger"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/rawarchive"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

func newFailedResponsesFixture(t *testing.T, upstreamURL string) (*logger.FailedRequestLog, string, *config.EnvConfig, *config.ConfigManager, *scheduler.ChannelScheduler) {
	t.Helper()
	dir := t.TempDir()
	sink, err := logger.NewRequestLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sink.Close(context.Background()) })
	cm := setupResponsesTestConfigManager(t, []config.UpstreamConfig{{Name: "fixture", ServiceType: "responses", BaseURL: upstreamURL, APIKeys: []string{"upstream-fixture-key"}}})
	s := scheduler.NewChannelScheduler(cm, metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), session.NewTraceAffinityManager(), nil)
	return sink, filepath.Join(dir, "request-logs.jsonl"), &config.EnvConfig{ProxyAccessKey: "secret-key", MaxRequestBodySize: 1 << 20, FailedRequestBodyLimit: 1 << 20}, cm, s
}

func TestFailedRequestPostCommitEOF(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial output\"}\n\n")
	}))
	defer upstream.Close()
	sink, path, env, cm, s := newFailedResponsesFixture(t, upstream.URL)
	r := gin.New()
	r.POST("/v1/responses", common.WithRequestLog(func() *logger.FailedRequestLog { return sink }, 1<<20, "responses", Handler(env, cm, session.NewSessionManager(time.Hour, 100, 100000), s)))
	w := performResponsesHandlerRequest(t, r, `{"model":"gpt-5","stream":true,"input":"post commit fixture"}`)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "partial output") || !strings.Contains(w.Body.String(), "response.incomplete") {
		t.Fatalf("unexpected stream: status=%d body=%s", w.Code, w.Body.String())
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var row struct {
		Outcome string `json:"outcome"`
		Final   struct {
			Kind      string `json:"kind"`
			Status    int    `json:"downstream_status"`
			Committed bool   `json:"downstream_committed"`
		} `json:"final"`
	}
	if err = json.Unmarshal(data, &row); err != nil {
		t.Fatal(err)
	}
	if row.Outcome != "failed" || row.Final.Kind != "stream_incomplete" || row.Final.Status != 200 || !row.Final.Committed || !strings.Contains(string(data), "post commit fixture") {
		t.Fatalf("unexpected diagnostic: %+v", row)
	}
}

func TestFailedRequestWebSocketOriginalFrame(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_empty\",\"status\":\"completed\",\"output\":[]}}\n\n")
	}))
	defer upstream.Close()
	_, _, env, cm, s := newFailedResponsesFixture(t, upstream.URL)
	dir := t.TempDir()
	collection := logger.NewRequestLogCollection(dir, "app.log")
	defer collection.Close(context.Background())
	r := gin.New()
	done := make(chan struct{})
	handler := WebSocketHandlerWithLogCollection(env, cm, session.NewSessionManager(time.Hour, 100, 100000), s, collection)
	r.GET("/:routePrefix/v1/responses", func(c *gin.Context) { defer close(done); handler(c) })
	server := httptest.NewServer(r)
	defer server.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/fixture/v1/responses", http.Header{"X-Api-Key": []string{"secret-key"}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	// Wait for a local warmup to complete on the same connection while disabled.
	if err := conn.WriteJSON(map[string]any{"type": "response.create", "model": "gpt-5", "generate": false}); err != nil {
		t.Fatal(err)
	}
	_ = readWebSocketJSONUntilType(t, conn, "response.completed")
	if err := collection.SetEnabled(true, nil); err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"frame-A", "frame-B"} {
		if err := conn.WriteJSON(map[string]any{"type": "response.create", "model": "gpt-5", "input": v, "client_metadata": map[string]string{"fixture": v}}); err != nil {
			t.Fatal(err)
		}
		_ = readWebSocketJSONUntilType(t, conn, "error")
	}
	_ = conn.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("bridge did not finish")
	}
	if err := collection.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "request-logs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("records=%d", len(lines))
	}
	ids := map[string]string{}
	for i, line := range lines {
		var row struct {
			Correlation string `json:"correlation_id"`
			Request     struct {
				Transport string         `json:"transport"`
				Body      map[string]any `json:"body"`
			} `json:"request"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		if row.Correlation == "" || ids[row.Correlation] != "" || row.Request.Transport != "websocket" || row.Request.Body != nil {
			t.Fatalf("invalid frame index %d", i)
		}
		ids[row.Correlation] = []string{"frame-A", "frame-B"}[i]
	}
	archiveDir := filepath.Join(dir, logger.RequestArchiveDirectory)
	files, err := filepath.Glob(filepath.Join(archiveDir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var m rawarchive.Manifest
		if err := json.Unmarshal(data, &m); err != nil {
			t.Fatal(err)
		}
		if m.Boundary != rawarchive.ClientRequest {
			continue
		}
		data, err = os.ReadFile(filepath.Join(archiveDir, m.Body))
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			Type, Input    string
			ClientMetadata map[string]string `json:"client_metadata"`
		}
		if err := json.Unmarshal(data, &body); err != nil {
			t.Fatal(err)
		}
		if ids[m.CorrelationID] == "" || body.Type != "response.create" || body.Input != ids[m.CorrelationID] || body.ClientMetadata["fixture"] != body.Input {
			t.Fatalf("wrong raw frame for index %s", m.CorrelationID)
		}
		delete(ids, m.CorrelationID)
	}
	if len(ids) != 0 {
		t.Fatal("missing indexed WebSocket frames")
	}
}

func TestFailedRequestEmptyStream(t *testing.T) {
	for _, recoverStream := range []bool{false, true} {
		t.Run(fmt.Sprint(recoverStream), func(t *testing.T) {
			var calls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				if n > 1 && recoverStream {
					fmt.Fprint(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_ok\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}]}}\n\n")
					return
				}
				if n > 1 {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusBadGateway)
					fmt.Fprint(w, `{"error":{"message":"diagnostic upstream failure", "api_key":"upstream-fixture-key"}}`)
					return
				}
				fmt.Fprint(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_empty\",\"status\":\"completed\",\"output\":[]}}\n\n")
			}))
			defer upstream.Close()
			dir := t.TempDir()
			sink, err := logger.NewRequestLog(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer sink.Close(context.Background())
			cm := setupResponsesTestConfigManager(t, []config.UpstreamConfig{{Name: "fixture", ServiceType: "responses", BaseURL: upstream.URL, APIKeys: []string{"upstream-fixture-key", "backup-fixture-key"}}})
			s := scheduler.NewChannelScheduler(cm, metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), session.NewTraceAffinityManager(), nil)
			env := &config.EnvConfig{ProxyAccessKey: "secret-key", MaxRequestBodySize: 1 << 20}
			r := gin.New()
			r.POST("/v1/responses", common.WithRequestLog(func() *logger.FailedRequestLog { return sink }, 1<<20, "responses", Handler(env, cm, session.NewSessionManager(time.Hour, 100, 100000), s)))
			w := performResponsesHandlerRequest(t, r, `{"model":"gpt-5","stream":true,"input":[{"role":"user","content":"keep original conversation"}],"api_key":"body-fixture-key"}`)
			if err := sink.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(dir, "request-logs.jsonl"))
			if err != nil {
				t.Fatalf("diagnostic missing (http=%d, calls=%d): %v", w.Code, calls.Load(), err)
			}
			var record struct {
				Outcome  string `json:"outcome"`
				Attempts []struct {
					Kind   string `json:"kind"`
					Status int    `json:"upstream_status"`
				} `json:"attempts"`
			}
			if err := json.Unmarshal(data, &record); err != nil {
				t.Fatal(err)
			}
			if len(record.Attempts) < 2 || record.Attempts[0].Kind != "empty_stream" || record.Attempts[0].Status != 200 {
				t.Fatalf("attempts=%+v", record.Attempts)
			}
			text := string(data)
			if recoverStream {
				if w.Code != 200 || record.Outcome != "recovered" || !strings.Contains(text, "keep original conversation") {
					t.Fatalf("recovery contract: http=%d outcome=%s", w.Code, record.Outcome)
				}
			} else if record.Outcome != "failed" || !strings.Contains(text, "keep original conversation") || !strings.Contains(text, "diagnostic upstream failure") {
				t.Fatalf("failure contract: http=%d outcome=%s", w.Code, record.Outcome)
			}
			for _, secret := range []string{"secret-key", "body-fixture-key", "upstream-fixture-key", "backup-fixture-key"} {
				if strings.Contains(text, secret) {
					t.Fatal("credential leaked")
				}
			}
		})
	}
}

func TestRequestChainStreamDeliveryOutcome(t *testing.T) {
	tests := []struct{ name, terminalEvent, wantEvent, wantOutcome string }{
		{"missing terminal", "", "response.incomplete", "failed"},
		{"upstream incomplete", `{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"upstream_error"}}}`, "response.incomplete", "failed"},
		{"output limit", `{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}`, "response.incomplete", "output_limit"},
		{"completed", `{"type":"response.completed","response":{"id":"resp_ok","status":"completed","output":[]}}`, "response.completed", "completed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial output\"}\n\n")
				if tc.terminalEvent != "" {
					fmt.Fprintf(w, "data: %s\n\n", tc.terminalEvent)
				}
			}))
			defer upstream.Close()
			_, _, env, cm, sch := newFailedResponsesFixture(t, upstream.URL)
			router := gin.New()
			router.POST("/v1/responses", Handler(env, cm, session.NewSessionManager(time.Hour, 100, 100000), sch))
			router.GET("/attempts/:correlationId", handlers.GetRequestAttempts(sch.GetAllChannelLogStores()))
			reply := performResponsesHandlerRequest(t, router, `{"model":"gpt-5","stream":true,"input":"hello"}`)
			if reply.Code != 200 || !strings.Contains(reply.Body.String(), "partial output") || !strings.Contains(reply.Body.String(), tc.wantEvent) {
				t.Fatalf("unexpected stream: status=%d body=%s", reply.Code, reply.Body.String())
			}
			rows := sch.GetChannelLogStore(scheduler.ChannelKindResponses).Get(metrics.GenerateMetricsIdentityKey(upstream.URL, "upstream-fixture-key", "responses"))
			if len(rows) != 1 || rows[0].RequestCorrelationID == "" {
				t.Fatalf("missing stream attempt")
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest("GET", "/attempts/"+rows[0].RequestCorrelationID, nil))
			var payload struct {
				Terminal, Complete bool
				FinalStatusCode    int
				FinalOutcome       string
			}
			if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
				t.Fatal(err)
			}
			if !payload.Terminal || !payload.Complete || payload.FinalStatusCode != 200 || payload.FinalOutcome != tc.wantOutcome {
				t.Fatalf("stream chain: %+v, want complete chain, outcome=%s and HTTP 200", payload, tc.wantOutcome)
			}
		})
	}
}
