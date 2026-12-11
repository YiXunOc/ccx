package gemini

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
)

func TestGeminiGatewayCapacityUsesGeminiErrorShape(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"message":"没有候选物理路由可承载当前上下文：输入估算 1636965 tokens，最大已知窗口 1050000 tokens（已过滤：gemini）","type":"server_error","code":"service_unavailable"}}`))
	}))
	defer upstream.Close()
	router := newGeminiTestRouter(t, config.UpstreamConfig{Name: "capacity", BaseURL: upstream.URL, APIKeys: []string{"sk-test"}, ServiceType: "gemini", Status: "active"})
	w := performGeminiHandlerRequest(t, router, "gemini-2.0-flash", `{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`)
	var got struct {
		Error struct {
			Code            int
			Status, Message string
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("status=%d body=%s err=%v", w.Code, w.Body.String(), err)
	}
	if w.Code != 400 || got.Error.Code != 400 || got.Error.Status != "INVALID_ARGUMENT" || !strings.Contains(got.Error.Message, "maximum context length") {
		t.Errorf("status=%d response=%+v", w.Code, got)
	}
}
