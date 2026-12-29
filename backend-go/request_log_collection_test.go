package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/chat"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/handlers/messages"
	"github.com/BenedictKing/ccx/internal/logger"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/middleware"
	"github.com/BenedictKing/ccx/internal/rawarchive"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/gin-gonic/gin"
)

func TestRequestLogCollectionEnableDisable(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	cm, err := config.NewConfigManager(path, "")
	if err != nil {
		t.Fatal(err)
	}
	defer cm.Close()
	t.Setenv("CCX_FAILED_REQUEST_LOG", "true")
	env := config.NewEnvConfig()
	env.ProxyAccessKey = "fixture-proxy-access-key"
	env.EnableResponseLogs = false
	collection := logger.NewRequestLogCollection(dir, "app.log")
	defer collection.Close(context.Background())
	r := gin.New()
	autopilot.RegisterRoutingConfigRoutes(r.Group("/api"), &autopilot.RoutingConfigDeps{CfgManager: cm, RequestLogs: collection})
	r.POST("/v1/messages/count_tokens", common.WithRequestLogCollection(collection, 1<<20, "messages.count_tokens", messages.CountTokensHandler(env, cm, nil)))
	request := func(method, route, body, key string) *httptest.ResponseRecorder {
		q := httptest.NewRequest(method, route, strings.NewReader(body))
		q.Header.Set("Content-Type", "application/json")
		q.Header.Set("X-Api-Key", key)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, q)
		return w
	}
	configRoute := "/api/smart-routing/config"
	proxyRoute := "/v1/messages/count_tokens"
	logPath := filepath.Join(dir, "request-logs.jsonl")
	off := request("GET", configRoute, "", "")
	if !strings.Contains(off.Body.String(), `"requestLogCollectionEnabled":false`) {
		t.Fatal(off.Body.String())
	}
	_ = request("POST", proxyRoute, `{"model":"before-enable"}`, env.ProxyAccessKey)
	_ = request("POST", proxyRoute, `{`, env.ProxyAccessKey)
	if _, err := os.Stat(logPath); !os.IsNotExist(err) || collection.Sink() != nil {
		t.Fatal("default-off created a collector or file")
	}
	for i := 0; i < 2; i++ {
		w := request("PUT", configRoute, `{"requestLogCollectionEnabled":true}`, "")
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"requestLogCollectionActive":true`) {
			t.Fatalf("enable: %d %s", w.Code, w.Body)
		}
	}
	if w := request("POST", proxyRoute, `{"model":"before-disable","messages":[{"role":"user","content":"success fixture"}]}`, env.ProxyAccessKey); w.Code != 200 {
		t.Fatal(w.Code)
	}
	_ = request("POST", proxyRoute, `{`, env.ProxyAccessKey)
	if w := request("PUT", configRoute, `{"requestLogCollectionEnabled":false}`, ""); w.Code != http.StatusOK || strings.Contains(w.Body.String(), `"requestLogCollectionEnabled":true`) {
		t.Fatalf("disable response: status=%d body=%s", w.Code, w.Body)
	}
	if collection.Sink() != nil {
		t.Fatal("disabled collection still publishes a sink to new requests")
	}
	if w := request("POST", proxyRoute, `{"model":"after-disable","messages":[{"role":"user","content":"must not capture"}]}`, env.ProxyAccessKey); w.Code != 200 {
		t.Fatal(w.Code)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "after-disable") {
		t.Fatal("a request received after disable was captured")
	}
	reloaded, err := config.NewConfigManager(path, "")
	if err != nil {
		t.Fatal(err)
	}
	defer reloaded.Close()
	if reloaded.GetPersistedAutopilotRouting().RequestLogCollectionEnabled {
		t.Fatal("disable did not persist")
	}
	if w := request("PUT", configRoute, `{"requestLogCollectionEnabled":false,"costPreference":"cost_first"}`, ""); w.Code != http.StatusBadRequest {
		t.Fatalf("mixed settings should be rejected: %d", w.Code)
	}
	_ = request("POST", proxyRoute, `{`, env.ProxyAccessKey)
	_ = request("POST", proxyRoute, `{"model":"unauthed"}`, "wrong")
	if err := collection.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The single switch must also archive the original inputs and outputs.
	archiveDir := filepath.Join(dir, "request-raw")
	manifests, _ := filepath.Glob(filepath.Join(archiveDir, "*.json"))
	if len(manifests) != 4 {
		t.Fatalf("want two raw boundaries per authenticated enabled request, got %d", len(manifests))
	}
	for _, file := range manifests {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var m rawarchive.Manifest
		if err := json.Unmarshal(data, &m); err != nil || !m.Complete || m.CorrelationID == "" {
			t.Fatalf("invalid manifest: %+v: %v", m, err)
		}
	}
	data, err = os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("want the pre-disable success and failure records, got %d", len(lines))
	}
	var success struct {
		Outcome string `json:"outcome"`
		Request struct {
			Body json.RawMessage `json:"body"`
		} `json:"request"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &success); err != nil || success.Outcome != "success" || len(success.Request.Body) != 0 || !strings.Contains(lines[0], `"raw_archive":true`) {
		t.Fatalf("success record missing: %v", err)
	}
	if !strings.Contains(lines[1], `"outcome":"failed"`) || strings.Contains(string(data), env.ProxyAccessKey) {
		t.Fatal("bad failure record or credential leak")
	}
	if _, err := os.Stat(filepath.Join(dir, "failed-requests.jsonl")); !os.IsNotExist(err) {
		t.Fatal("legacy log created")
	}
}

func TestRequestLogCollectionRestoresOnlyConfirmedRawCapture(t *testing.T) {
	dir := t.TempDir()
	archiveDir := filepath.Join(dir, logger.RequestArchiveDirectory)
	t.Setenv("CCX_RAW_ARCHIVE_DIR", archiveDir)
	t.Setenv("CCX_RAW_ARCHIVE_PROTOCOLS", "responses") // No longer admits or filters requests.
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(`{"autopilot":{"requestLogCollectionEnabled":true}}`), 0600); err != nil {
		t.Fatal(err)
	}
	cm, err := config.NewConfigManager(path, "")
	if err != nil {
		t.Fatal(err)
	}
	defer cm.Close()
	collection := logger.NewRequestLogCollection(dir, "app.log")
	defer collection.Close(context.Background())
	cfg := cm.GetPersistedAutopilotRouting()
	if !cfg.RequestLogCollectionEnabled || cfg.RequestLogRawConfirmed {
		t.Fatalf("not a legacy configuration: %+v", cfg)
	}
	if err := restoreRequestLogCollection(collection, cfg); err != nil {
		t.Fatal(err)
	}
	if collection.Capture().Archive != nil || collection.Sink() != nil {
		t.Fatal("legacy state or environment enabled raw capture")
	}
	if _, err := os.Stat(archiveDir); !os.IsNotExist(err) {
		t.Fatalf("disabled startup created archive: %v", err)
	}

	r := gin.New()
	autopilot.RegisterRoutingConfigRoutes(r.Group("/api"), &autopilot.RoutingConfigDeps{CfgManager: cm, RequestLogs: collection})
	q := httptest.NewRequest(http.MethodPut, "/api/smart-routing/config", strings.NewReader(`{"requestLogCollectionEnabled":true}`))
	q.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, q)
	if w.Code != 200 {
		t.Fatalf("confirm enable: %d %s", w.Code, w.Body)
	}
	if err := collection.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	reloaded, err := config.NewConfigManager(path, "")
	if err != nil {
		t.Fatal(err)
	}
	defer reloaded.Close()
	collection = logger.NewRequestLogCollection(dir, "app.log")
	defer collection.Close(context.Background())
	if err := restoreRequestLogCollection(collection, reloaded.GetPersistedAutopilotRouting()); err != nil {
		t.Fatal(err)
	}
	capture := collection.Capture()
	if capture.Sink == nil || !capture.Archive.Matches("chat") {
		t.Fatal("confirmed opt-in did not restore both writers for all protocols")
	}
}

func TestRequestLogCollectionRetainsExpiryWhenDisabled(t *testing.T) {
	dir := t.TempDir()
	archiveDir := filepath.Join(dir, logger.RequestArchiveDirectory)
	if err := os.Mkdir(archiveDir, 0700); err != nil {
		t.Fatal(err)
	}
	expired := filepath.Join(archiveDir, "ccxraw-0123456789abcdef0123456789abcdef-1.json")
	if err := os.WriteFile(expired, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(expired, old, old); err != nil {
		t.Fatal(err)
	}
	collection := logger.NewRequestLogCollection(dir, "app.log")
	if err := restoreRequestLogCollection(collection, config.AutopilotRoutingConfig{}); err != nil {
		t.Fatal(err)
	}
	if collection.Capture().Archive != nil || collection.Sink() != nil {
		t.Fatal("maintenance started request capture")
	}
	if err := collection.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(expired); !os.IsNotExist(err) {
		t.Fatalf("expired archive not cleaned: %v", err)
	}
}

func TestRequestLogCollectionArchivesExactSSE(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		upstreamCount, downstreamCount int
	}{
		{"repeat_from_upstream", 2, 2},
		{"repeat_at_exit_observation", 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const delta = `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":\"北京\"}"}}]}}]}`
			const first = `data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"lookup"}}]}}]}`
			const finish = `data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`
			sse := first + "\r\n\r\n" + strings.Repeat(delta+"\r\n\r\n", tc.upstreamCount) + finish + "\r\n\r\ndata: [DONE]\r\n\r\n"
			sent := make(chan []byte, 2)
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				sent <- b
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, sse)
			}))
			defer up.Close()
			dir := t.TempDir()
			cfg := config.Config{ChatUpstream: []config.UpstreamConfig{{Name: "fixture", ServiceType: "openai", BaseURL: up.URL, APIKeys: []string{"upstream-fixture"}, Status: "active"}}}
			path := filepath.Join(dir, "config.json")
			data, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			cm, err := config.NewConfigManager(path, "")
			if err != nil {
				t.Fatal(err)
			}
			defer cm.Close()
			collection := logger.NewRequestLogCollection(dir, "app.log")
			defer collection.Close(context.Background())
			r := gin.New()
			autopilot.RegisterRoutingConfigRoutes(r.Group("/api"), &autopilot.RoutingConfigDeps{CfgManager: cm, RequestLogs: collection})
			upstreams := [5]*metrics.MetricsManager{}
			for i := range upstreams {
				upstreams[i] = metrics.NewMetricsManager()
				defer upstreams[i].Stop()
			}
			aff := session.NewTraceAffinityManager()
			defer aff.Stop()
			sch := scheduler.NewChannelScheduler(cm, upstreams[0], upstreams[1], upstreams[2], upstreams[3], upstreams[4], aff, nil)
			env := &config.EnvConfig{ProxyAccessKey: "proxy-fixture", MaxRequestBodySize: 1 << 20}
			h := chat.Handler(env, cm, sch)
			if tc.upstreamCount != tc.downstreamCount {
				// Fault injection only: a client-write boundary emits an extra delta.
				base := h
				h = func(c *gin.Context) { c.Writer = &duplicateToolDeltaWriter{ResponseWriter: c.Writer}; base(c) }
			}
			r.POST("/v1/chat/completions", common.WithRequestLogCollection(collection, 1<<20, "chat", func(c *gin.Context) { c.Next() }), middleware.ProxyAuthMiddleware(env), h)
			q := httptest.NewRequest(http.MethodPut, "/api/smart-routing/config", strings.NewReader(`{"requestLogCollectionEnabled":true}`))
			q.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			r.ServeHTTP(w, q)
			if w.Code != 200 {
				t.Fatalf("enable: %d %s", w.Code, w.Body)
			}
			const input = ` { "model":"fixture", "messages":[{"role":"user","content":"测试"}], "tools": [{"type":"function","function":{"name":"lookup","parameters":{"type":"object"}}}], "stream":true } `
			q = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(input))
			q.Header.Set("Content-Type", "application/json")
			q.Header.Set("X-Api-Key", env.ProxyAccessKey)
			w = httptest.NewRecorder()
			r.ServeHTTP(w, q)
			if w.Code != 200 || strings.Count(w.Body.String(), `"arguments"`) != tc.downstreamCount {
				t.Fatalf("unexpected downstream: %d %s", w.Code, w.Body)
			}
			if len(sent) != 1 {
				t.Fatalf("outbound sends=%d", len(sent))
			}
			if err = collection.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			rowBytes, err := os.ReadFile(filepath.Join(dir, "request-logs.jsonl"))
			var row struct {
				Correlation string `json:"correlation_id"`
				Raw         bool   `json:"raw_archive"`
				Attempts    []struct {
					ID string `json:"attempt_id"`
				} `json:"attempts"`
			}
			if err != nil || json.Unmarshal(rowBytes, &row) != nil || row.Correlation == "" || !row.Raw || len(row.Attempts) != 1 {
				t.Fatalf("bad index: %s (%v)", rowBytes, err)
			}
			want := map[string][]byte{rawarchive.ClientRequest: []byte(input), rawarchive.UpstreamRequest: <-sent, rawarchive.UpstreamResponse: []byte(sse), rawarchive.ClientResponse: w.Body.Bytes()}
			archiveDir := filepath.Join(dir, logger.RequestArchiveDirectory)
			files, err := filepath.Glob(filepath.Join(archiveDir, "*.json"))
			if err != nil || len(files) != len(want) {
				t.Fatalf("files=%d: %v", len(files), err)
			}
			var transport string
			for _, file := range files {
				b, err := os.ReadFile(file)
				var m rawarchive.Manifest
				if err != nil || json.Unmarshal(b, &m) != nil || !m.Complete || m.CorrelationID != row.Correlation {
					t.Fatalf("bad manifest: %s (%v)", b, err)
				}
				if strings.HasPrefix(m.Boundary, "upstream_") {
					if transport == "" {
						transport = m.TransportID
					}
					if transport == "" || m.TransportID != transport || m.AttemptID != row.Attempts[0].ID {
						t.Fatalf("wrong attempt: %+v", m)
					}
				}
				body, err := os.ReadFile(filepath.Join(archiveDir, m.Body))
				expected, ok := want[m.Boundary]
				if err != nil || !ok || !bytes.Equal(body, expected) {
					t.Fatalf("boundary %s does not match application bytes (%v)", m.Boundary, err)
				}
				delete(want, m.Boundary)
			}
		})
	}
}

type duplicateToolDeltaWriter struct{ gin.ResponseWriter }

func (w *duplicateToolDeltaWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if err == nil && bytes.Contains(p, []byte(`"arguments"`)) {
		_, err = w.ResponseWriter.Write(p)
	}
	return n, err
}

func (w *duplicateToolDeltaWriter) WriteString(s string) (int, error) { return w.Write([]byte(s)) }

func TestRequestLogCollectionUnavailableDoesNotPersist(t *testing.T) {
	for _, name := range []string{"disabled", "ordinary log collision", "invalid destination", "invalid archive destination"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			cm, err := config.NewConfigManager(filepath.Join(dir, "config.json"), "")
			if err != nil {
				t.Fatal(err)
			}
			defer cm.Close()
			logDir, file := dir, "app.log"
			switch name {
			case "disabled":
				logDir = "none"
			case "ordinary log collision":
				file = "request-logs.jsonl"
			case "invalid archive destination":
				if err := os.WriteFile(filepath.Join(dir, logger.RequestArchiveDirectory), nil, 0600); err != nil {
					t.Fatal(err)
				}
			case "invalid destination":
				if err := os.Mkdir(filepath.Join(dir, "request-logs.jsonl"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			collection := logger.NewRequestLogCollection(logDir, file)
			defer collection.Close(context.Background())
			r := gin.New()
			autopilot.RegisterRoutingConfigRoutes(r.Group("/api"), &autopilot.RoutingConfigDeps{CfgManager: cm, RequestLogs: collection})
			req := httptest.NewRequest("PUT", "/api/smart-routing/config", strings.NewReader(`{"requestLogCollectionEnabled":true}`))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			if w.Code != http.StatusServiceUnavailable || collection.Sink() != nil || cm.GetPersistedAutopilotRouting().RequestLogCollectionEnabled {
				t.Fatalf("unavailable enable unexpectedly applied: HTTP %d", w.Code)
			}
		})
	}
}
