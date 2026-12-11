package chat

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/BenedictKing/ccx/internal/warmup"
	"github.com/gin-gonic/gin"
)

func TestChatGatewayCapacityAllChannelsReturnCapacityError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(503)
		_, _ = w.Write([]byte(`{"error":{"message":"没有候选物理路由可承载当前上下文：输入估算 1636965 tokens，最大已知窗口 1050000 tokens（已过滤：chat）","type":"server_error","code":"service_unavailable"}}`))
	}))
	defer server.Close()
	channels := []config.UpstreamConfig{
		{Name: "first", BaseURL: server.URL, APIKeys: []string{"key-one"}, ServiceType: "openai", Status: "active"},
		{Name: "second", BaseURL: server.URL, APIKeys: []string{"key-two"}, ServiceType: "openai", Status: "active"},
	}
	cm := setupChatTestConfigManager(t, channels)
	ms := make([]*metrics.MetricsManager, 5)
	for i := range ms {
		ms[i] = metrics.NewMetricsManager()
		defer ms[i].Stop()
	}
	sched := scheduler.NewChannelScheduler(cm, ms[0], ms[1], ms[2], ms[3], ms[4], session.NewTraceAffinityManager(), warmup.NewURLManager(30*time.Second, 3))
	router := gin.New()
	router.POST("/v1/chat/completions", Handler(&config.EnvConfig{ProxyAccessKey: "secret-key", MaxRequestBodySize: 1024 * 1024}, cm, sched))
	w := performChatHandlerRequest(t, router, `{"model":"gpt-6.1-sol","messages":[{"role":"user","content":"hi"}]}`)
	if calls.Load() != 2 || w.Code != 400 || !strings.Contains(w.Body.String(), `"code":"context_length_exceeded"`) {
		t.Errorf("calls=%d status=%d body=%s", calls.Load(), w.Code, w.Body.String())
	}
}
