package chat

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/BenedictKing/ccx/internal/warmup"
	"github.com/gin-gonic/gin"
	"time"
)

func TestChatGatewayCapacityStopsSingleAndMultiChannel(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, multi := range []bool{false, true} {
		name := "single"
		if multi {
			name = "multi"
		}
		t.Run(name, func(t *testing.T) {
			var firstCount, secondCount atomic.Int32
			capacity := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				firstCount.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"没有候选物理路由可承载当前上下文：输入估算 1636965 tokens，最大已知窗口 1050000 tokens（已过滤：[chat:3]zorv-cc actual=gpt-6.1-sol input=1636965>1050000 totalBudget=1636966）","type":"server_error","param":"","code":"service_unavailable"}}`))
			}))
			defer capacity.Close()
			next := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				secondCount.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"ok","object":"chat.completion","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
			}))
			defer next.Close()
			upstreams := []config.UpstreamConfig{{Name: "capacity", BaseURL: capacity.URL, APIKeys: []string{"key-one", "key-two"}, ServiceType: "openai", Status: "active"}}
			if multi {
				upstreams = append(upstreams, config.UpstreamConfig{Name: "next", BaseURL: next.URL, APIKeys: []string{"key-next"}, ServiceType: "openai", Status: "active"})
			}
			cm := setupChatTestConfigManager(t, upstreams)
			mm := metrics.NewMetricsManager()
			rm := metrics.NewMetricsManager()
			gm := metrics.NewMetricsManager()
			chatm := metrics.NewMetricsManager()
			im := metrics.NewMetricsManager()
			defer mm.Stop()
			defer rm.Stop()
			defer gm.Stop()
			defer chatm.Stop()
			defer im.Stop()
			schedulerInstance := scheduler.NewChannelScheduler(cm, mm, rm, gm, chatm, im, session.NewTraceAffinityManager(), warmup.NewURLManager(30*time.Second, 3))
			env := &config.EnvConfig{ProxyAccessKey: "secret-key", MaxRequestBodySize: 1024 * 1024}
			router := gin.New()
			router.POST("/v1/chat/completions", Handler(env, cm, schedulerInstance))
			w := performChatHandlerRequest(t, router, `{"model":"gpt-6.1-sol","messages":[{"role":"user","content":"hi"}],"stream":false}`)
			if multi {
				if w.Code != http.StatusOK || secondCount.Load() != 1 || !strings.Contains(w.Body.String(), `"id":"ok"`) {
					t.Fatalf("independent channel must serve request: status=%d first=%d second=%d body=%s", w.Code, firstCount.Load(), secondCount.Load(), w.Body.String())
				}
				if cm.IsKeyFailed("key-one", "Chat") {
					t.Error("capacity marked key failed")
				}
				return
			}
			var result struct {
				Error struct{ Code, Type, Message string }
			}
			if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
				t.Fatalf("status=%d body=%q err=%v", w.Code, w.Body.String(), err)
			}
			if w.Code != 400 || result.Error.Code != "context_length_exceeded" || result.Error.Type != "invalid_request_error" || !strings.Contains(result.Error.Message, "maximum context length is 1050000") {
				t.Errorf("status=%d response=%+v", w.Code, result)
			}
			if firstCount.Load() != 1 || secondCount.Load() != 0 {
				t.Errorf("upstream attempts first=%d second=%d", firstCount.Load(), secondCount.Load())
			}
			if cm.IsKeyFailed("key-one", "Chat") {
				t.Error("gateway capacity marked key failed")
			}
		})
	}
}
