package common_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/chat"
	"github.com/BenedictKing/ccx/internal/handlers/gemini"
	"github.com/BenedictKing/ccx/internal/handlers/messages"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
)

func TestGlobalKeyOrderGenerationProtocols(t *testing.T) {
	const emptyMessage = `{"id":"msg_empty","type":"message","role":"assistant","model":"sample-any-model","content":[],"stop_reason":"end_turn","usage":{"input_tokens":8,"output_tokens":0}}`
	const validMessage = `{"id":"msg_1","type":"message","role":"assistant","model":"sample-any-model","content":[{"type":"text","text":"fallback-ok"}],"stop_reason":"end_turn","usage":{"input_tokens":8,"output_tokens":4}}`
	const messageBody = `{"model":"sample-any-model","max_tokens":32,"messages":[{"role":"user","content":"hello"}]}`
	const streamBody = `{"model":"sample-any-model","stream":true,"max_tokens":32,"messages":[{"role":"user","content":"hello"}]}`
	const streamStart = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":" + emptyMessage + "}\n\n"
	const streamStop = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	const streamContent = `event: content_block_start
 data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

 event: content_block_delta
 data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"fallback-ok"}}

 event: content_block_stop
 data: {"type":"content_block_stop","index":0}

 event: message_delta
 data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":4}}

 `
	validStream := streamStart + strings.ReplaceAll(streamContent, "\n ", "\n") + streamStop
	for _, tc := range []struct {
		name, service, path, body, response, a1Response, contentType, want string
		handler                                                            func(*config.EnvConfig, *config.ConfigManager, *scheduler.ChannelScheduler) gin.HandlerFunc
	}{
		{"messages", "claude", "/v1/messages", messageBody, validMessage, "", "application/json", "A1,B1,A2", messages.Handler},
		{"messages_short_empty", "claude", "/v1/messages", messageBody, validMessage, emptyMessage, "application/json", "A1,B1,A2", messages.Handler},
		{"messages_short_empty_stream", "claude", "/v1/messages", streamBody, validStream, streamStart + streamStop, "text/event-stream", "A1,B1,A2", messages.Handler},
		{"messages_short_empty_unpriced", "claude", "/v1/messages", messageBody, validMessage, emptyMessage, "application/json", "B1,A1,A1,A2", messages.Handler},
		{"messages_short_empty_legacy", "claude", "/v1/messages", messageBody, validMessage, emptyMessage, "application/json", "A1,A1,A2", messages.Handler},
		{"chat", "openai", "/v1/chat/completions", `{"model":"sample-any-model","messages":[{"role":"user","content":"hello"}]}`, `{"id":"chatcmpl_1","object":"chat.completion","model":"sample-any-model","choices":[{"index":0,"message":{"role":"assistant","content":"fallback-ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":8,"completion_tokens":4,"total_tokens":12}}`, "", "application/json", "A1,B1,A2", chat.Handler},
		{"gemini", "gemini", "/v1/models/sample-any-model:generateContent", `{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`, `{"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"fallback-ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":8,"candidatesTokenCount":4,"totalTokenCount":12}}`, "", "application/json", "A1,B1,A2", gemini.Handler},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempts := make(chan string, 8)
			server := func(label string, reject bool) *httptest.Server {
				h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					attempts <- label
					w.Header().Set("Content-Type", tc.contentType)
					if label == "A1" && tc.a1Response != "" {
						fmt.Fprint(w, tc.a1Response)
						return
					}
					if reject {
						w.WriteHeader(502)
						fmt.Fprint(w, `{"error":{"message":"temporary upstream failure"}}`)
						return
					}
					fmt.Fprint(w, tc.response)
				}))
				t.Cleanup(h.Close)
				return h
			}
			a, b, c := server("A1", true), server("B1", true), server("A2", false)
			on := true
			low, mid, high := 0.0, 1.0, 2.0
			cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{ManualOrderEnabled: &on}}
			channels := []config.UpstreamConfig{
				{Name: "A", ChannelUID: "ch_A", ServiceType: tc.service, Priority: 1, Status: "active", BaseURL: a.URL, BaseURLs: []string{a.URL, c.URL}, APIKeys: []string{"alpha", "gamma"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "alpha", BaseURL: a.URL, RelativePrice: &low}, {Key: "gamma", BaseURL: c.URL, RelativePrice: &high}}},
				{Name: "B", ChannelUID: "ch_B", ServiceType: tc.service, Priority: 2, Status: "active", BaseURL: b.URL, APIKeys: []string{"beta"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "beta", RelativePrice: &mid}}},
			}
			switch tc.name {
			case "chat":
				cfg.ChatUpstream = channels
			case "messages", "messages_short_empty", "messages_short_empty_stream", "messages_short_empty_unpriced", "messages_short_empty_legacy":
				switch tc.name {
				case "messages_short_empty_unpriced":
					channels[0].APIKeyConfigs[0].RelativePrice = nil
					channels[0].APIKeyConfigs[1].RelativePrice = nil
				case "messages_short_empty_legacy":
					for i := range channels {
						for j := range channels[i].APIKeyConfigs {
							channels[i].APIKeyConfigs[j].RelativePrice = nil
						}
					}
				}
				cfg.Upstream = channels
			case "gemini":
				cfg.GeminiUpstream = channels
			}
			env := newAffinityTestEnv(t, cfg)
			defer env.cleanup()
			cm := env.scheduler.GetConfigManager()
			router := autopilot.NewSmartRouter(nil, nil, nil, cm)
			env.scheduler.SetCandidateFilterProvider(func(ctx context.Context, _ scheduler.ChannelKind, _ string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
				p, _ := autopilot.RequestProfileFromContext(ctx)
				return router.CandidateFilterForWithActual(&p)
			})
			w := httptest.NewRecorder()
			g := newTestGinContext(w)
			g.Request = httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			g.Request.Header.Set("Content-Type", "application/json")
			g.Request.Header.Set("X-API-Key", "fixture-proxy")
			g.Request.Header.Set("X-Cost-Preference", "cost_first")
			if tc.name == "gemini" {
				g.Params = gin.Params{{Key: "modelAction", Value: "/sample-any-model:generateContent"}}
			}
			tc.handler(&config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}, cm, env.scheduler)(g)
			var got []string
			for len(attempts) > 0 {
				got = append(got, <-attempts)
			}
			if w.Code != 200 || !strings.Contains(w.Body.String(), "fallback-ok") || strings.Join(got, ",") != tc.want {
				t.Fatalf("outbound=%v status=%d body=%s", got, w.Code, w.Body.String())
			}
		})
	}
}
