package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/chat"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/handlers/gemini"
	"github.com/BenedictKing/ccx/internal/handlers/messages"
	"github.com/BenedictKing/ccx/internal/logger"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/gin-gonic/gin"
)

func TestFailedRequestOtherStreamingProtocols(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, test := range []struct{ protocol, path, route, service, body, stream string }{
		{"messages", "/v1/messages", "/v1/messages", "claude", `{"model":"claude-test","max_tokens":32,"stream":true,"messages":[{"role":"user","content":"original fixture"}]}`, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"},
		{"chat", "/fixture/v1/chat/completions", "/:routePrefix/v1/chat/completions", "openai", `{"model":"gpt-test","stream":true,"messages":[{"role":"user","content":"original fixture"}]}`, "data: [DONE]\n\n"},
		{"gemini", "/fixture/v1beta/models/gemini-test:streamGenerateContent", "/:routePrefix/v1beta/models/*modelAction", "gemini", `{"contents":[{"role":"user","parts":[{"text":"original fixture"}]}]}`, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"role\":\"model\"}]},\"finishReason\":\"STOP\"}]}\n\n"},
	} {
		t.Run(test.protocol, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, test.stream)
			}))
			defer upstream.Close()
			u := []config.UpstreamConfig{{Name: "fixture", BaseURL: upstream.URL, ServiceType: test.service, APIKeys: []string{"fixture-upstream-key"}, Status: "active"}}
			cfg := config.Config{}
			switch test.protocol {
			case "messages":
				cfg.Upstream = u
			case "chat":
				cfg.ChatUpstream = u
			case "gemini":
				cfg.GeminiUpstream = u
			}
			dir := t.TempDir()
			cfgPath := filepath.Join(dir, "config.json")
			data, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(cfgPath, data, 0600); err != nil {
				t.Fatal(err)
			}
			cm, err := config.NewConfigManager(cfgPath, "")
			if err != nil {
				t.Fatal(err)
			}
			defer cm.Close()
			s := scheduler.NewChannelScheduler(cm, metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), session.NewTraceAffinityManager(), nil)
			env := &config.EnvConfig{ProxyAccessKey: "fixture-proxy-key", MaxRequestBodySize: 1 << 20}
			var handler gin.HandlerFunc
			switch test.protocol {
			case "messages":
				handler = messages.Handler(env, cm, s)
			case "chat":
				handler = chat.Handler(env, cm, s)
			case "gemini":
				handler = gemini.Handler(env, cm, s)
			}
			sink, err := logger.NewRequestLog(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer sink.Close(context.Background())
			r := gin.New()
			r.POST(test.route, common.WithRequestLog(func() *logger.FailedRequestLog { return sink }, 1<<20, test.protocol, handler))
			req := httptest.NewRequest(http.MethodPost, test.path, strings.NewReader(test.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Api-Key", "fixture-proxy-key")
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			if err = sink.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			row, err := os.ReadFile(filepath.Join(dir, "request-logs.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			if !json.Valid(row) || !strings.Contains(string(row), `"kind":"empty_stream"`) || !strings.Contains(string(row), "original fixture") {
				t.Fatalf("diagnostic missing for %s, HTTP %d: %s", test.protocol, w.Code, row)
			}
		})
	}
}
