package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/handlers/messages"
	"github.com/BenedictKing/ccx/internal/logger"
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
	r.POST("/v1/messages/count_tokens", common.WithRequestLog(collection.Sink, 1<<20, "messages.count_tokens", messages.CountTokensHandler(env, cm, nil)))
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
	if err := json.Unmarshal([]byte(lines[0]), &success); err != nil || success.Outcome != "success" || !strings.Contains(string(success.Request.Body), "success fixture") {
		t.Fatalf("success record missing: %v", err)
	}
	if !strings.Contains(lines[1], `"outcome":"failed"`) || strings.Contains(string(data), env.ProxyAccessKey) {
		t.Fatal("bad failure record or credential leak")
	}
	if _, err := os.Stat(filepath.Join(dir, "failed-requests.jsonl")); !os.IsNotExist(err) {
		t.Fatal("legacy log created")
	}
}

func TestRequestLogCollectionUnavailableDoesNotPersist(t *testing.T) {
	for _, name := range []string{"disabled", "ordinary log collision", "invalid destination"} {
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
