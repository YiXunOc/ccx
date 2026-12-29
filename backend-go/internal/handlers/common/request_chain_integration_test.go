package common_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers"
	"github.com/BenedictKing/ccx/internal/handlers/messages"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
)

func TestRequestChainMessagesToResponses(t *testing.T) {
	const requestModel = "claude-sonnet-5"
	const targetModel = "gpt-5.4"
	const aKey, bKey, cKey = "fixture-messages-key", "fixture-responses-one", "fixture-responses-two"
	hits := make(chan string, 8)
	replyFailure := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(502)
		_, _ = io.WriteString(w, `{"error":{"message":"temporary upstream failure"}}`)
	}
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits <- "a"
		if r.URL.Path != "/v1/messages" {
			t.Errorf("Messages upstream path=%s", r.URL.Path)
		}
		replyFailure(w)
	}))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		hits <- auth
		var payload struct{ Model string }
		_ = json.NewDecoder(r.Body).Decode(&payload)
		if r.URL.Path != "/v1/responses" || payload.Model != targetModel {
			t.Errorf("Responses path=%s model=%s", r.URL.Path, payload.Model)
		}
		if auth == "Bearer "+bKey {
			replyFailure(w)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"resp_ok","object":"response","model":"gpt-5.4","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"fallback-ok"}]}],"usage":{"input_tokens":3,"output_tokens":1,"total_tokens":4}}`)
	}))
	defer b.Close()
	cfg := config.Config{AutopilotRouting: config.DefaultAutopilotRoutingConfig(),
		Upstream: []config.UpstreamConfig{{Name: "A", ChannelUID: "chain-messages", AccountUID: "fixture-account", AutoManaged: true, BaseURL: a.URL, APIKeys: []string{aKey}, ServiceType: "claude", Status: "active", Priority: 1},
			{Name: "unused", ChannelUID: "chain-unused", BaseURL: a.URL, APIKeys: []string{"fixture-unused"}, SupportedModels: []string{"unrelated"}, Status: "active", Priority: 9}},
		ResponsesUpstream: []config.UpstreamConfig{{Name: "B", ChannelUID: "chain-responses", AccountUID: "fixture-account", AutoManaged: true, BaseURL: b.URL, APIKeys: []string{bKey, cKey}, ServiceType: "responses", Status: "active", Priority: 2, ModelMapping: map[string]string{requestModel: targetModel}}},
	}
	env := newAffinityTestEnv(t, cfg)
	defer env.cleanup()
	env.scheduler.SetCandidateFilterProvider(func(context.Context, scheduler.ChannelKind, string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
		return func(rows []scheduler.ChannelInfo, _ func(scheduler.ChannelInfo) *config.UpstreamConfig, _ func(scheduler.ChannelInfo, *config.UpstreamConfig) bool) ([]scheduler.ChannelInfo, error) {
			return rows, nil
		}, nil
	})
	router := gin.New()
	router.POST("/v1/messages", messages.Handler(&config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}, env.scheduler.GetConfigManager(), env.scheduler))
	query := handlers.GetRequestAttempts(env.scheduler.GetAllChannelLogStores())
	for _, kind := range []string{"messages", "responses"} {
		router.GET("/api/"+kind+"/requests/:correlationId/attempts", query)
	}
	req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-5","max_tokens":32,"messages":[{"role":"user","content":"hello"}]}`))
	req.Header.Set("X-API-Key", "fixture-proxy")
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	var order []string
	for len(hits) > 0 {
		order = append(order, <-hits)
	}
	if w.Code != 200 || !strings.Contains(w.Body.String(), "fallback-ok") || strings.Join(order, ",") != "a,Bearer "+bKey+",Bearer "+cKey {
		t.Fatalf("response=%d, outbound order=%v, body=%s", w.Code, order, w.Body.String())
	}
	first := env.scheduler.GetChannelLogStore(scheduler.ChannelKindMessages).Get(metrics.GenerateMetricsIdentityKey(a.URL, aKey, "claude"))
	if len(first) != 1 || first[0].RequestCorrelationID == "" {
		t.Fatalf("missing Messages record: %v", first)
	}
	for _, kind := range []string{"messages", "responses"} {
		w = httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("GET", "/api/"+kind+"/requests/"+first[0].RequestCorrelationID+"/attempts", nil))
		var got struct {
			Complete, Terminal                                           bool
			AttemptCount, RetryCount, ChannelRetryCount, FinalStatusCode int
			Attempts                                                     []metrics.ChannelLog
			FinalOutcome                                                 string
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if !got.Complete || !got.Terminal || got.AttemptCount != 3 || len(got.Attempts) != 3 || got.RetryCount != 2 || got.ChannelRetryCount != 1 || got.FinalStatusCode != 200 || got.FinalOutcome != "completed" {
			t.Fatalf("%s query returned incomplete chain: %+v", kind, got)
		}
		for i, want := range []string{"initial", "channel_fallback", "key_retry"} {
			row := got.Attempts[i]
			if row.AttemptSeq != i+1 || row.AttemptKind != want || (i > 0 && row.RetryOfRequestID != got.Attempts[i-1].RequestID) {
				t.Fatalf("%s attempt %d metadata: %+v", kind, i+1, row)
			}
		}
		for _, key := range []string{aKey, bKey, cKey} {
			if strings.Contains(w.Body.String(), key) {
				t.Fatalf("%s query leaked fixture Key", kind)
			}
		}
	}
}
