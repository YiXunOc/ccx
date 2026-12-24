package common

import (
	"bytes"
	"errors"
	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/BenedictKing/ccx/internal/warmup"
	"github.com/gin-gonic/gin"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRedirectModelRejectionDoesNotPenalizeUpstream(t *testing.T) {
	first, redirected, markedURL := 0, 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/responses" {
			first++
			w.Header().Set("Location", "/v1beta/models/replacement:generateContent")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		redirected++
		w.WriteHeader(200)
	}))
	defer server.Close()
	cm, sch, mm, cleanup := newTestFailoverDependencies(t, config.UpstreamConfig{Name: "redirect", ChannelUID: "ch_redirect", BaseURL: server.URL, APIKeys: []string{"fixture"}, Status: "active", ServiceType: "openai"})
	defer cleanup()
	up := &cm.GetConfig().Upstream[0]
	body := []byte(`{"model":"requested","input":"hi"}`)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))
	handled, _, _, _, _, err := TryUpstreamWithAllKeys(c, &config.EnvConfig{}, cm, sch, scheduler.ChannelKindResponses, "Responses", mm, up, []warmup.URLLatencyResult{{URL: server.URL}}, body, nil, false,
		func(u *config.UpstreamConfig, failed map[string]bool) (string, error) {
			return cm.GetNextAPIKey(u, failed, "Responses")
		},
		func(c *gin.Context, u *config.UpstreamConfig, _ string) (*http.Request, error) {
			return http.NewRequestWithContext(c.Request.Context(), http.MethodPost, u.BaseURL+"/v1/responses", bytes.NewReader(GetEffectiveRequestBody(c, body)))
		},
		nil, func(string) { markedURL++ }, nil,
		func(_ *gin.Context, resp *http.Response, _ *config.UpstreamConfig, _ string, _ []byte) (*types.Usage, error) {
			resp.Body.Close()
			return nil, nil
		}, "requested", "", 0, sch.GetChannelLogStore(scheduler.ChannelKindResponses))
	if handled || !errors.Is(err, ErrRequestModelMismatch) || first != 1 || redirected != 0 || markedURL != 0 {
		t.Fatalf("handled=%t err=%v first=%d redirected=%d urlPenalty=%d", handled, err, first, redirected, markedURL)
	}
	logs := sch.GetChannelLogStore(scheduler.ChannelKindResponses).Get(metrics.GenerateMetricsIdentityKey(server.URL, "fixture", "openai"))
	if len(logs) != 1 || logs[0].StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("redirect log lost status: %+v", logs)
	}
	if !mm.ModelCircuit().IsAvailable(up.ChannelUID, metrics.ModelCircuitKeyHash("fixture"), "requested") {
		t.Fatal("local model rejection isolated upstream")
	}
	if cm.IsKeyFailed("fixture", "Responses") {
		t.Fatal("local model rejection marked key failed")
	}
}

func TestRequestModelContractRejectsAutomaticReplacement(t *testing.T) {
	for _, source := range []string{"selection", "endpoint", "provider"} {
		t.Run(source, func(t *testing.T) {
			hits := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits++; _, _ = w.Write([]byte(`{"ok":true}`)) }))
			defer server.Close()
			cm, sch, mm, cleanup := newTestFailoverDependencies(t, config.UpstreamConfig{Name: "contract", ChannelUID: "ch_contract", BaseURL: server.URL, APIKeys: []string{"fixture"}, Status: "active", ServiceType: "openai"})
			defer cleanup()
			body := []byte(`{"model":"requested","input":"hi"}`)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))
			var opts []TryUpstreamOption
			if source == "selection" {
				opts = append(opts, WithExecutionModel("replacement"))
			}
			if source == "endpoint" {
				opts = append(opts, WithEndpointAttemptPolicy(&autopilot.EndpointAttemptPolicy{ResolvedTargetForBinding: func(_, _, _ string) (*autopilot.ResolvedRouteTarget, string) {
					return &autopilot.ResolvedRouteTarget{Model: "replacement"}, ""
				}}))
			}
			handled, _, _, _, _, err := TryUpstreamWithAllKeys(c, &config.EnvConfig{}, cm, sch, scheduler.ChannelKindResponses, "Responses", mm, &cm.GetConfig().Upstream[0], []warmup.URLLatencyResult{{URL: server.URL}}, body, nil, false,
				func(u *config.UpstreamConfig, failed map[string]bool) (string, error) {
					return cm.GetNextAPIKey(u, failed, "Responses")
				},
				func(c *gin.Context, u *config.UpstreamConfig, _ string) (*http.Request, error) {
					out := GetEffectiveRequestBody(c, body)
					if source == "provider" {
						out = []byte(`{"model":"replacement"}`)
					}
					return http.NewRequestWithContext(c.Request.Context(), http.MethodPost, u.BaseURL, bytes.NewReader(out))
				}, nil, nil, nil,
				func(_ *gin.Context, resp *http.Response, _ *config.UpstreamConfig, _ string, _ []byte) (*types.Usage, error) {
					_ = resp.Body.Close()
					return nil, nil
				}, "requested", "", 0, sch.GetChannelLogStore(scheduler.ChannelKindResponses), opts...)
			if handled || err == nil || hits != 0 {
				t.Fatalf("source=%s handled=%t err=%v outbound=%d", source, handled, err, hits)
			}
			stats := mm.ToResponseMultiURL(0, []string{server.URL}, []string{"fixture"}, "openai", 0)
			if stats.RequestCount != 0 || stats.FailureCount != 0 {
				t.Fatalf("local rejection changed upstream metrics: %+v", stats)
			}
		})
	}
}
