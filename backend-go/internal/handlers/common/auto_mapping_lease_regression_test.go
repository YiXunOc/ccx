package common

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/BenedictKing/ccx/internal/warmup"
	"github.com/gin-gonic/gin"
)

func TestManualMappedPhysicalLegacyCircuitPreventsOutbound(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var outbound atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		outbound.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	cm, sch, mm, cleanup := newTestFailoverDependencies(t, config.UpstreamConfig{
		Name: "auto", ChannelUID: "auto-legacy", BaseURL: server.URL,
		APIKeys: []string{"sk-physical"}, Status: "active", ServiceType: "openai", AutoManaged: true, ModelMapping: map[string]string{"alias": "physical"},
	})
	defer cleanup()
	up := &cm.GetConfig().Upstream[0]
	tracker := sch.GetResponsesMetricsManager().ModelCircuit()
	hash := metrics.ModelCircuitKeyHash("sk-physical")
	tracker.RecordModelFailure(up.ChannelUID, hash, "physical", "broken")
	tracker.RecordModelFailure(up.ChannelUID, hash, "physical", "broken")
	policy := &autopilot.EndpointAttemptPolicy{ResolvedTargetForBinding: func(_, _, _ string) (*autopilot.ResolvedRouteTarget, string) {
		return &autopilot.ResolvedRouteTarget{Model: "physical"}, ""
	}}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	body := []byte(`{"model":"alias","input":"ping","stream":false}`)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(string(body)))
	_, _, _, _, _, _ = TryUpstreamWithAllKeys(c, config.NewEnvConfig(), cm, sch,
		scheduler.ChannelKindResponses, "Responses", mm, up,
		[]warmup.URLLatencyResult{{URL: server.URL, OriginalIdx: 0}}, body, nil, false,
		func(u *config.UpstreamConfig, failed map[string]bool) (string, error) {
			return cm.GetNextAPIKey(u, failed, "Responses")
		},
		func(c *gin.Context, u *config.UpstreamConfig, key string) (*http.Request, error) {
			return http.NewRequestWithContext(c.Request.Context(), http.MethodPost, u.BaseURL, strings.NewReader(string(GetEffectiveRequestBody(c, nil))))
		}, nil, nil, nil,
		func(c *gin.Context, resp *http.Response, u *config.UpstreamConfig, key string, body []byte) (*types.Usage, error) {
			defer resp.Body.Close()
			return nil, nil
		}, "alias", "", 0, sch.GetChannelLogStore(scheduler.ChannelKindResponses), WithEndpointAttemptPolicy(policy))
	if got := outbound.Load(); got != 0 {
		t.Fatalf("legacy-isolated physical model sent %d attempts", got)
	}
}

// Automatic mapping resolves only after key selection; both gate and accounting
// must follow the physical request, not the ingress alias.
func TestManualMappedTransientCircuitUsesPhysicalModel(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var outbound atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		outbound.Add(1)
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":{"message":"temporary gateway failure","type":"server_error"}}`))
	}))
	defer server.Close()
	cm, sch, mm, cleanup := newTestFailoverDependencies(t, config.UpstreamConfig{
		Name: "auto", ChannelUID: "auto-physical", BaseURL: server.URL,
		APIKeys: []string{"sk-physical"}, Status: "active", ServiceType: "openai", AutoManaged: true, ModelMapping: map[string]string{"alias": "physical"},
	})
	defer cleanup()
	up := &cm.GetConfig().Upstream[0]
	policy := &autopilot.EndpointAttemptPolicy{ResolvedTargetForBinding: func(_, _, _ string) (*autopilot.ResolvedRouteTarget, string) {
		return &autopilot.ResolvedRouteTarget{Model: "physical"}, ""
	}}
	run := func() {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		body := []byte(`{"model":"alias","input":"ping","stream":false}`)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(string(body)))
		_, _, _, _, _, _ = TryUpstreamWithAllKeys(c, config.NewEnvConfig(), cm, sch,
			scheduler.ChannelKindResponses, "Responses", mm, up,
			[]warmup.URLLatencyResult{{URL: server.URL, OriginalIdx: 0}}, body, nil, false,
			func(u *config.UpstreamConfig, failed map[string]bool) (string, error) {
				return cm.GetNextAPIKey(u, failed, "Responses")
			},
			func(c *gin.Context, u *config.UpstreamConfig, key string) (*http.Request, error) {
				return http.NewRequestWithContext(c.Request.Context(), http.MethodPost, u.BaseURL, strings.NewReader(string(GetEffectiveRequestBody(c, nil))))
			}, nil, nil, nil,
			func(c *gin.Context, resp *http.Response, u *config.UpstreamConfig, key string, body []byte) (*types.Usage, error) {
				defer resp.Body.Close()
				return nil, nil
			}, "alias", "", 0, sch.GetChannelLogStore(scheduler.ChannelKindResponses), WithEndpointAttemptPolicy(policy))
	}
	for i := 0; i < 3; i++ {
		run()
	}
	tracker := sch.GetResponsesMetricsManager().ModelCircuit()
	hash := metrics.ModelCircuitKeyHash("sk-physical")
	if tracker.IsAvailable(up.ChannelUID, hash, "physical") {
		t.Fatal("physical model must be isolated after transient failure")
	}
	if !tracker.IsAvailable(up.ChannelUID, hash, "alias") {
		t.Fatal("alias must not inherit physical-model isolation")
	}
	run()
	if got := outbound.Load(); got != 3 {
		t.Fatalf("isolated physical model sent %d requests; want 3", got)
	}
}
