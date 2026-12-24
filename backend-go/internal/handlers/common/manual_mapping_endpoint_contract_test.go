package common

import (
	"bytes"
	"encoding/json"
	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/BenedictKing/ccx/internal/warmup"
	"github.com/gin-gonic/gin"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestManualMappingRetainsEndpointFiltersAndSingleHop(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var hitFirst, hitSecond int
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { hitFirst++; w.WriteHeader(http.StatusTeapot) }))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitSecond++
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Model != "selected-big" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer second.Close()
	cm, sch, mm, cleanup := newTestFailoverDependencies(t, config.UpstreamConfig{Name: "overflow", ChannelUID: "ch_overflow", Status: "active", ServiceType: "openai", BaseURL: first.URL, BaseURLs: []string{first.URL, second.URL}, APIKeys: []string{"test"}, ModelMapping: map[string]string{"original": "selected-big", "selected-big": "wrong-target"}})
	defer cleanup()
	up := &cm.GetConfig().Upstream[0]
	policy := &autopilot.EndpointAttemptPolicy{
		FilterURLs: func(urls []string) []string { return []string{second.URL} },
		ResolvedTargetForBinding: func(_, _, _ string) (*autopilot.ResolvedRouteTarget, string) {
			return &autopilot.ResolvedRouteTarget{Model: "wrong-target"}, ""
		},
	}
	body := []byte(`{"model":"original","input":"hi"}`)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))
	handled, _, _, _, _, err := TryUpstreamWithAllKeys(c, config.NewEnvConfig(), cm, sch,
		scheduler.ChannelKindResponses, "Responses", mm, up,
		[]warmup.URLLatencyResult{{URL: first.URL}, {URL: second.URL, OriginalIdx: 1}}, body, nil, false,
		func(u *config.UpstreamConfig, failed map[string]bool) (string, error) {
			return cm.GetNextAPIKey(u, failed, "Responses")
		},
		func(c *gin.Context, u *config.UpstreamConfig, _ string) (*http.Request, error) {
			return http.NewRequestWithContext(c.Request.Context(), http.MethodPost, u.BaseURL, bytes.NewReader(GetEffectiveRequestBody(c, body)))
		}, nil, nil, nil,
		func(_ *gin.Context, resp *http.Response, _ *config.UpstreamConfig, _ string, _ []byte) (*types.Usage, error) {
			_ = resp.Body.Close()
			return nil, nil
		}, "original", "", 0, sch.GetChannelLogStore(scheduler.ChannelKindResponses),
		WithEndpointAttemptPolicy(policy))
	if !handled || err != nil || hitFirst != 0 || hitSecond != 1 {
		t.Fatalf("handled=%v err=%v hits=(%d,%d), want policy-filtered second URL", handled, err, hitFirst, hitSecond)
	}
	t.Logf("manual mapping retained with policyURL=second actualHits first=%d second=%d", hitFirst, hitSecond)
}

// TestTryUpstreamCircuitBindsExecutionModel 验证跨模型执行时模型级熔断按执行模型
