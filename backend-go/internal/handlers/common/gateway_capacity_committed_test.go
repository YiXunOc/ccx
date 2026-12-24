package common

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/racing"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/BenedictKing/ccx/internal/warmup"
	"github.com/gin-gonic/gin"
)

func TestGatewayCapacityAfterShadowCommittedDoesNotOverwriteClient(t *testing.T) {
	gin.SetMode(gin.TestMode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(503)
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
	shadow, _ := gin.CreateTestContext(real)
	shadow.Writer = newRacingBranchWriter(clientWriter)
	setBranchContext(shadow, gate, racing.RoleShadow, 1)
	if !racingClaimClientCommit(shadow) {
		t.Fatal("shadow claim failed")
	}
	shadow.JSON(200, gin.H{"ok": true})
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
	if handled || err != racing.ErrRacingSuperseded || real.Code != 200 || !strings.Contains(real.Body.String(), `"ok":true`) || strings.Contains(real.Body.String(), "context_length_exceeded") {
		t.Errorf("handled=%v err=%v code=%d body=%s", handled, err, real.Code, real.Body.String())
	}
}
