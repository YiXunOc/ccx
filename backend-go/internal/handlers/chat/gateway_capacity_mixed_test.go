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

func TestChatGatewayCapacityMixedFailuresPreferRealUpstreamError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, capacityFirst := range []bool{true, false} {
		name := "real-first"
		if capacityFirst {
			name = "capacity-first"
		}
		t.Run(name, func(t *testing.T) {
			var capacitySends, realSends atomic.Int32
			capacity := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				capacitySends.Add(1)
				w.WriteHeader(503)
				_, _ = w.Write([]byte(`{"error":{"message":"没有候选物理路由可承载当前上下文：输入估算 1636965 tokens，最大已知窗口 1050000 tokens（已过滤：chat）","type":"server_error","code":"service_unavailable"}}`))
			}))
			defer capacity.Close()
			real := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				realSends.Add(1)
				w.WriteHeader(502)
				_, _ = w.Write([]byte(`{"error":{"message":"actual outage","type":"server_error","code":"bad_gateway"}}`))
			}))
			defer real.Close()
			channels := []config.UpstreamConfig{
				{Name: "capacity", BaseURL: capacity.URL, APIKeys: []string{"key-cap"}, ServiceType: "openai", Status: "active"},
				{Name: "real", BaseURL: real.URL, APIKeys: []string{"key-real"}, ServiceType: "openai", Status: "active"},
			}
			if !capacityFirst {
				channels[0], channels[1] = channels[1], channels[0]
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
			if capacitySends.Load() != 1 || realSends.Load() != 1 || w.Code == 400 || !strings.Contains(w.Body.String(), "actual outage") {
				t.Errorf("capacity=%d real=%d status=%d body=%s", capacitySends.Load(), realSends.Load(), w.Code, w.Body.String())
			}
		})
	}
}
