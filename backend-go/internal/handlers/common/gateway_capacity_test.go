package common

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/racing"
	"github.com/BenedictKing/ccx/internal/ratelimit"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/BenedictKing/ccx/internal/warmup"
	"github.com/gin-gonic/gin"
)

const gatewayCapacityBody = `{"error":{"message":"没有候选物理路由可承载当前上下文：输入估算 1636965 tokens，最大已知窗口 1050000 tokens（已过滤：[chat:3]zorv-cc actual=gpt-6.1-sol input=1636965>1050000 totalBudget=1636966）","type":"server_error","param":"","code":"service_unavailable"}}`

// A failed candidate must not claim the racing writer. A final error must be
// written through the real writer only after every candidate has failed.
func TestGatewayCapacityRacingBranchLeavesClientWriterForShadow(t *testing.T) {
	gin.SetMode(gin.TestMode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(gatewayCapacityBody))
	}))
	defer server.Close()
	upstream := config.UpstreamConfig{Name: "capacity", BaseURL: server.URL, APIKeys: []string{"test-key"}, Status: "active", ServiceType: "openai"}
	cfg, sched, rm, cleanup := newTestFailoverDependencies(t, upstream)
	defer cleanup()
	real := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(real)
	clientWriter := c.Writer
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"test-model"}`))
	gate := racing.NewGate()
	gate.RegisterCancel(0, func() {})
	gate.RegisterCancel(1, func() {})
	c.Writer = newRacingBranchWriter(clientWriter)
	setBranchContext(c, gate, racing.RolePrimary, 0)
	handled, _, _, _, _, err := TryUpstreamWithAllKeys(c, config.NewEnvConfig(), cfg, sched, scheduler.ChannelKindChat,
		"Chat", rm, &upstream, []warmup.URLLatencyResult{{URL: server.URL}}, []byte(`{"model":"test-model"}`), nil, false,
		func(_ *config.UpstreamConfig, _ map[string]bool) (string, error) { return "test-key", nil },
		func(c *gin.Context, up *config.UpstreamConfig, _ string) (*http.Request, error) {
			return http.NewRequestWithContext(c.Request.Context(), http.MethodPost, up.BaseURL, strings.NewReader(`{"model":"test-model"}`))
		}, nil, nil, nil,
		func(_ *gin.Context, _ *http.Response, _ *config.UpstreamConfig, _ string, _ []byte) (*types.Usage, error) {
			t.Error("unexpected success")
			return nil, nil
		},
		"test-model", "", 0, sched.GetChannelLogStore(scheduler.ChannelKindChat))
	if handled || gate.Claimed() || real.Body.Len() != 0 || real.Code != 200 {
		t.Errorf("candidate committed: handled=%v claimed=%v status=%d body=%s", handled, gate.Claimed(), real.Code, real.Body.String())
	}
	if _, ok := scheduler.AsContextCapacityError(err); !ok {
		t.Errorf("expected typed capacity failure, got %v", err)
	}
	shadow, _ := gin.CreateTestContext(real)
	shadow.Writer = newRacingBranchWriter(clientWriter)
	setBranchContext(shadow, gate, racing.RoleShadow, 1)
	if !racingClaimClientCommit(shadow) {
		t.Fatal("shadow could not claim after capacity failure")
	}
	shadow.JSON(200, gin.H{"ok": true})
	if real.Code != 200 || !strings.Contains(real.Body.String(), `"ok":true`) {
		t.Errorf("shadow client response: %d %s", real.Code, real.Body.String())
	}
}

// A provider's own context limit is not evidence that every physical route is
// exhausted; the next endpoint must still be reachable.
func TestGatewaySingleEndpointContextErrorCanFailOver(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var first, second atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/first" {
			first.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"context_length_exceeded","type":"invalid_request_error","message":"This model's maximum context length is 1050000 tokens. However, you requested 1636965 tokens."}}`))
			return
		}
		second.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	upstream := config.UpstreamConfig{Name: "endpoint-limit", BaseURL: server.URL, APIKeys: []string{"test-key"}, Status: "active", ServiceType: "openai"}
	cfg, channelScheduler, routeMetrics, cleanup := newTestFailoverDependencies(t, upstream)
	defer cleanup()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"test-model"}`))
	handled, successKey, _, _, _, err := TryUpstreamWithAllKeys(c, config.NewEnvConfig(), cfg, channelScheduler, scheduler.ChannelKindMessages,
		"Messages", routeMetrics, &upstream,
		[]warmup.URLLatencyResult{{URL: server.URL + "/first"}, {URL: server.URL + "/second"}},
		[]byte(`{"model":"test-model","messages":[]}`), nil, false,
		func(_ *config.UpstreamConfig, failed map[string]bool) (string, error) {
			if failed["test-key"] {
				return "", nil
			}
			return "test-key", nil
		},
		func(c *gin.Context, up *config.UpstreamConfig, _ string) (*http.Request, error) {
			return http.NewRequestWithContext(c.Request.Context(), http.MethodPost, up.BaseURL, strings.NewReader(`{"model":"test-model"}`))
		}, nil, nil, nil,
		func(_ *gin.Context, resp *http.Response, _ *config.UpstreamConfig, _ string, _ []byte) (*types.Usage, error) {
			defer resp.Body.Close()
			return nil, nil
		}, "test-model", "", 0, channelScheduler.GetChannelLogStore(scheduler.ChannelKindMessages))
	if !handled || successKey != "test-key" || err != nil || first.Load() != 1 || second.Load() != 1 {
		t.Errorf("handled=%v key=%q err=%v first=%d second=%d", handled, successKey, err, first.Load(), second.Load())
	}
}

func TestGatewayGlobalCapacityStopsOutboundFailover(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, kind := range []scheduler.ChannelKind{scheduler.ChannelKindChat, scheduler.ChannelKindMessages, scheduler.ChannelKindResponses} {
		t.Run(string(kind), func(t *testing.T) {
			var sends atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sends.Add(1)
				w.Header().Set("Retry-After", "120")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(gatewayCapacityBody))
			}))
			defer server.Close()
			upstream := config.UpstreamConfig{Name: "capacity", ChannelUID: "ch-capacity-test", BaseURL: server.URL, APIKeys: []string{"test-key-1", "test-key-2"}, Status: "active", ServiceType: "openai"}
			cfg, schedulerInstance, _, cleanup := newTestFailoverDependencies(t, upstream)
			defer cleanup()
			rm := ratelimit.NewManager()
			defer rm.Stop()
			schedulerInstance.SetRateLimitManager(rm)
			limiter := rm.GetOrCreate(ChannelAPIType(kind), 0, ratelimit.Config{AutoFromHeaders: true})
			routeMetrics := schedulerInstance.GetMetricsManagerForRoute(scheduler.ChannelRouteRef{Kind: string(kind), Index: 0})
			if routeMetrics == nil {
				t.Fatal("missing route metrics")
			}
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/test", strings.NewReader(`{"model":"test-model"}`))
			var hinted int
			originalSignal := ratelimit.UpstreamSignalCallback
			ratelimit.SetUpstreamSignalCallback(func(_ string, _ string, _ string, _ string, _ string, _ bool, _ int64, _ http.Header, _ int, _ string) {
				hinted++
			})
			defer ratelimit.SetUpstreamSignalCallback(originalSignal)
			kindName := ChannelAPIType(kind)
			handled, _, _, failoverErr, _, lastErr := TryUpstreamWithAllKeys(c, config.NewEnvConfig(), cfg, schedulerInstance, kind, kindName, routeMetrics, &upstream,
				[]warmup.URLLatencyResult{{URL: server.URL}, {URL: server.URL}}, []byte(`{"model":"test-model","messages":[]}`), nil, false,
				func(_ *config.UpstreamConfig, failed map[string]bool) (string, error) {
					if !failed[upstream.APIKeys[0]] {
						return upstream.APIKeys[0], nil
					}
					return upstream.APIKeys[1], nil
				},
				func(c *gin.Context, _ *config.UpstreamConfig, _ string) (*http.Request, error) {
					return http.NewRequestWithContext(c.Request.Context(), http.MethodPost, server.URL, strings.NewReader(`{"model":"test-model"}`))
				},
				nil, nil, nil,
				func(_ *gin.Context, _ *http.Response, _ *config.UpstreamConfig, _ string, _ []byte) (*types.Usage, error) {
					t.Error("unexpected success callback")
					return nil, nil
				},
				"test-model", "", 0, schedulerInstance.GetChannelLogStore(kind))
			if handled || failoverErr != nil {
				t.Errorf("handled=%v failover=%v err=%v", handled, failoverErr, lastErr)
			}
			if _, ok := scheduler.AsContextCapacityError(lastErr); !ok {
				t.Errorf("capacity error missing: %v", lastErr)
			}
			if got := sends.Load(); got != 1 {
				t.Errorf("outbound sends=%d, want 1", got)
			}
			HandleAllKeysFailed(c, failoverErr, lastErr, kindName)
			if w.Code != 400 {
				t.Errorf("status=%d body=%s", w.Code, w.Body.String())
			}
			var response struct {
				Error struct{ Code, Type, Message string }
			}
			if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
				t.Fatal(err)
			}
			if kind != scheduler.ChannelKindGemini && (response.Error.Code != "context_length_exceeded" || response.Error.Type != "invalid_request_error" || !strings.Contains(response.Error.Message, "maximum context length is 1050000")) {
				t.Errorf("error response=%+v", response)
			}
			if hinted != 0 {
				t.Errorf("limiter discoverer signals=%d", hinted)
			}
			if cfg.IsKeyFailed(upstream.APIKeys[0], kindName) {
				t.Error("key marked failed")
			}
			if !routeMetrics.ModelCircuit().IsAvailable(upstream.ChannelUID, metrics.ModelCircuitKeyHash(upstream.APIKeys[0]), "test-model") {
				t.Error("model transient recovery changed")
			}
			if _, learned := channelCompatCache.ContextLimit(upstream.ChannelUID, metrics.ModelCircuitKeyHash(upstream.APIKeys[0]), "test-model"); learned {
				t.Error("global capacity rejection learned endpoint context limit")
			}
			if cooled, _ := limiter.InCooldown(time.Now()); cooled {
				t.Error("Retry-After cooled the existing limiter")
			}
			if deferred, _, cooldown := schedulerInstance.ShouldDeferForRateLimit(kind, 0, "", ratelimit.Config{}, time.Now()); deferred || cooldown {
				t.Errorf("channel cooldown=%v deferred=%v", cooldown, deferred)
			}
			serviceType := scheduler.NormalizedMetricsServiceType(kind, upstream.ServiceType)
			snapshot := routeMetrics.GetKeyMetrics(server.URL, upstream.APIKeys[0], serviceType)
			if snapshot == nil || snapshot.ActiveRequests != 0 || snapshot.FailureCount != 1 || snapshot.ConsecutiveFailures != 0 || snapshot.CircuitState != metrics.CircuitStateClosed {
				t.Errorf("metrics=%+v", snapshot)
			}
			logs := schedulerInstance.GetChannelLogStore(kind).Get(metrics.GenerateMetricsIdentityKey(server.URL, upstream.APIKeys[0], serviceType))
			if len(logs) != 1 || logs[0].Status != metrics.StatusFailed || logs[0].StatusCode != http.StatusBadRequest {
				t.Errorf("channel logs=%+v, want one completed 400 failure", logs)
			}
		})
	}
}
