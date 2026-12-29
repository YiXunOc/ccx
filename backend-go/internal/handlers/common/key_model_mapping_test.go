package common

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/BenedictKing/ccx/internal/warmup"
	"github.com/gin-gonic/gin"
)

func TestKeyModelMappingRetryRecomputesTarget(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var seen []string
	var seenMu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model string `json:"model"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		seenMu.Lock()
		seen = append(seen, body.Model)
		seenMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("X-Test-Key") == "sk-a" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"invalid_request_error","message":"Unsupported model C"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	cm, sch, mm, cleanup := newTestFailoverDependencies(t, config.UpstreamConfig{
		Name: "manual-rejected", ChannelUID: "ch-manual-rejected", BaseURL: server.URL, APIKeys: []string{"sk-a", "sk-b"}, Status: "active", ServiceType: "openai", ModelMapping: map[string]string{"A": "B", "C": "wrong"},
		APIKeyConfigs: keyMappingConfigs(t),
	})
	defer cleanup()
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	original := []byte(`{"model":"A","messages":[]}`)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(original))
	cfg := cm.GetConfig()
	up := &cfg.Upstream[0]
	handled, key, _, _, _, lastErr := TryUpstreamWithAllKeys(c, config.NewEnvConfig(), cm, sch, scheduler.ChannelKindMessages, "Messages", mm, up,
		[]warmup.URLLatencyResult{{URL: server.URL, OriginalIdx: 0}}, original, nil, false,
		func(up *config.UpstreamConfig, failed map[string]bool) (string, error) {
			return cm.GetNextAPIKey(up, failed, "Messages")
		},
		func(c *gin.Context, copy *config.UpstreamConfig, key string) (*http.Request, error) {
			req, err := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, copy.BaseURL, bytes.NewReader(GetEffectiveRequestBody(c, nil)))
			if err == nil {
				req.Header.Set("X-Test-Key", key)
			}
			return req, err
		}, func(string) {}, nil, nil,
		func(c *gin.Context, resp *http.Response, copy *config.UpstreamConfig, key string, body []byte) (*types.Usage, error) {
			_ = resp.Body.Close()
			return nil, nil
		}, "A", "", 0, sch.GetChannelLogStore(scheduler.ChannelKindMessages))
	seenMu.Lock()
	defer seenMu.Unlock()
	if !handled || key != "sk-b" || lastErr != nil || len(seen) != 2 || seen[0] != "C" || seen[1] != "B" {
		t.Fatalf("handled=%v key=%s last=%v seen=%v", handled, key, lastErr, seen)
	}
}

func keyMappingConfigs(t *testing.T) []config.APIKeyConfig {
	t.Helper()
	var configs []config.APIKeyConfig
	if err := json.Unmarshal([]byte(`[{"key":"sk-a","modelMapping":{"A":"C"},"availableModels":["C"]},{"key":"sk-b","availableModels":["B"]}]`), &configs); err != nil {
		t.Fatal(err)
	}
	return configs
}
