package autopilot

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestHandleProviderQualityProbeRejectsInvalidRepetitions(t *testing.T) {
	gin.SetMode(gin.TestMode)
	probe, _, endpoint := newProviderQualityProbeFixture(t, "https://example.invalid", "sk-handler-test", 3)
	router := gin.New()
	router.POST("/api/health-center/provider-quality/probe", handleProviderQualityProbe(probe))

	body := `{"endpointUid":"` + endpoint.EndpointUID + `","modelId":"test-model","repetitions":4}`
	req := httptest.NewRequest(http.MethodPost, "/api/health-center/provider-quality/probe", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)

	if resp.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
	}
	if !strings.Contains(resp.Body.String(), `"code":"invalid_repetitions"`) {
		t.Fatalf("body=%s", resp.Body.String())
	}
	if state := probe.BudgetState(); state.Used != 0 {
		t.Fatalf("无效请求不应消耗预算: %+v", state)
	}
}

func TestHandleProviderQualityProbeKeepsFailedTimingOutOfProfile(t *testing.T) {
	gin.SetMode(gin.TestMode)
	hits := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits++
		w.Header().Set("Content-Type", "text/event-stream")
		if hits == 1 {
			_, _ = io.WriteString(w, qualityChatSuccess)
			return
		}
		if hits == 2 {
			// First text arrived, but no successful terminal.
			_, _ = io.WriteString(w, `data: {"choices":[{"delta":{"content":"part"}}]}`+"\n\n")
			return
		}
		_, _ = io.WriteString(w, ": ping\n\n")
	}))
	defer server.Close()
	probe, store, endpoint := newProviderQualityProbeFixture(t, server.URL, "test-key", 4)
	router := gin.New()
	const route = "/api/health-center/provider-quality/probe"
	router.POST(route, handleProviderQualityProbe(probe))
	request := func(body string) ProviderQualityProbeResult {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, route, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp := httptest.NewRecorder()
		router.ServeHTTP(resp, req)
		var got ProviderQualityProbeResult
		if err := json.Unmarshal(resp.Body.Bytes(), &got); resp.Code != http.StatusOK || err != nil {
			t.Fatalf("status=%d body=%s err=%v", resp.Code, resp.Body.String(), err)
		}
		if got.Samples[len(got.Samples)-1].FirstContentMs == nil && !strings.Contains(resp.Body.String(), `"firstContentMs":null`) {
			t.Fatalf("missing explicit null: %s", resp.Body.String())
		}
		return got
	}
	first := request(`{"endpointUid":"` + endpoint.EndpointUID + `","modelId":"test-model","repetitions":3}`)
	if !first.Persisted || first.SuccessCount != 1 || first.Score < .333 || first.Score > .334 || first.Confidence != .2 || first.Budget.Used != 3 || first.Samples[0].FirstContentMs == nil || first.Samples[1].FirstContentMs == nil || first.Samples[1].ErrorCode != "stream_incomplete" || first.Samples[2].FirstContentMs != nil {
		t.Fatalf("mixed samples: %+v", first)
	}
	second := request(`{"endpointUid":"` + endpoint.EndpointUID + `","modelId":"test-model"}`)
	if second.Persisted || second.PersistNote != "no_valid_sample" || second.SuccessCount != 0 || second.Budget.Used != 4 || second.Samples[0].FirstContentMs != nil {
		t.Fatalf("all failed: %+v", second)
	}
	stored := store.Get(endpoint.ChannelUID, endpoint.ChannelKind, computeMetricsIdentityKey(server.URL, "test-key", "openai"), "test-model")
	if stored == nil || stored.ProviderQualityScore != first.Score || stored.ProviderQualityFirstContentMs == nil || *stored.ProviderQualityFirstContentMs != *first.Samples[0].FirstContentMs {
		t.Fatalf("failed probe overwrote evidence: %+v", stored)
	}
}

func TestHandleProviderQualityProbeNilProbe(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.POST("/probe", handleProviderQualityProbe(nil))
	req := httptest.NewRequest(http.MethodPost, "/probe", strings.NewReader(`{}`))
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)
	if resp.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
	}
}
