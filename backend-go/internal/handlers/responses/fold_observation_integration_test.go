package responses

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/logger"
	"github.com/BenedictKing/ccx/internal/observability"
	"github.com/BenedictKing/ccx/internal/providers"
	"github.com/BenedictKing/ccx/internal/rawarchive"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/BenedictKing/ccx/internal/types"
	"github.com/gin-gonic/gin"
)

func TestFoldContinuationArchiveMatchesIndexedAttempts(t *testing.T) {
	var requests atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if requests.Add(1) > 1 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, ` {"error":{"message":"fixture"}} `)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\"}}\n\n"+
			"data: {\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}\n\n"+
			"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"output\":[{\"id\":\"rs_1\",\"type\":\"reasoning\",\"encrypted_content\":\"fixture\",\"summary\":[]}],\"usage\":{\"input_tokens\":1,\"output_tokens\":518,\"output_tokens_details\":{\"reasoning_tokens\":516}}}}\n\n")
	}))
	defer upstream.Close()
	_, _, env, cm, scheduler := newFailedResponsesFixture(t, upstream.URL)
	dir := t.TempDir()
	logs := logger.NewRequestLogCollection(dir, "app.log")
	defer logs.Close(context.Background())
	if err := logs.SetEnabled(true, nil); err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/v1/responses", common.WithRequestLogCollection(logs, 1<<20, "responses", Handler(env, cm, session.NewSessionManager(time.Hour, 100, 100000), scheduler)))
	out := performResponsesHandlerRequest(t, router, `{"model":"gpt-5","stream":true,"input":"fixture"}`)
	if out.Code != 200 || !strings.Contains(out.Body.String(), `"response.incomplete"`) {
		t.Fatalf("fixture did not reach continuation: %d %s", out.Code, out.Body)
	}
	if err := logs.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "request-logs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var row struct {
		ID       string `json:"correlation_id"`
		Attempts []struct {
			ID     string `json:"attempt_id"`
			Status int    `json:"upstream_status"`
		} `json:"attempts"`
	}
	if err := json.Unmarshal(data, &row); err != nil {
		t.Fatal(err)
	}
	archiveDir := filepath.Join(dir, logger.RequestArchiveDirectory)
	files, err := filepath.Glob(filepath.Join(archiveDir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	transport := map[string]string{}
	observation := map[string]int{}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var m rawarchive.Manifest
		if err = json.Unmarshal(data, &m); err != nil {
			t.Fatal(err)
		}
		if m.CorrelationID != row.ID {
			t.Fatalf("wrong correlation: %+v", m)
		}
		if !strings.HasPrefix(m.Boundary, "upstream_") {
			continue
		}
		matches := 0
		for _, a := range row.Attempts {
			if m.AttemptID == a.ID && (m.Boundary == rawarchive.UpstreamRequest || m.Status == a.Status) {
				matches++
			}
		}
		if matches != 1 || m.TransportID == "" {
			t.Fatalf("unindexed upstream boundary: %+v (indexed: %+v)", m, row.Attempts)
		}
		if prior := transport[m.AttemptID]; prior != "" && prior != m.TransportID {
			t.Fatal("transport ID changed within one send")
		}
		transport[m.AttemptID] = m.TransportID
		observation[m.AttemptID]++
	}
	if len(row.Attempts) != 2 || len(transport) != 2 || transport[row.Attempts[0].ID] == transport[row.Attempts[1].ID] || observation[row.Attempts[0].ID] != 2 || observation[row.Attempts[1].ID] != 2 {
		t.Fatalf("expected two indexed sends with separate transports: %+v %v", row, observation)
	}
}

// Exercise the real provider conversion, SendRequest and observed transport.
func TestFoldContinuationObservationIntegration(t *testing.T) {
	for _, mode := range []string{"summary", "failed", "all"} {
		for _, failure := range []string{"http500", "send_error"} {
			t.Run(mode+"/"+failure, func(t *testing.T) {
				var requestsMu sync.Mutex
				requests := 0
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					requestsMu.Lock()
					requests++
					requestsMu.Unlock()
					_, _ = io.Copy(io.Discard, r.Body)
					if failure == "send_error" {
						conn, _, err := w.(http.Hijacker).Hijack()
						if err != nil {
							t.Error(err)
							return
						}
						_ = conn.Close()
						return
					}
					w.WriteHeader(500)
					_, _ = io.WriteString(w, "PRIVATE-UPSTREAM-ERROR")
				}))
				defer srv.Close()
				recorder := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(recorder)
				body := []byte(`{"model":"test","input":[],"stream":true}`)
				c.Request = httptest.NewRequest("POST", "/v1/responses", strings.NewReader(string(body)))
				recorded := 0
				o := observability.NewObserver(mode, observability.Context{}, func(s observability.Summary) { recorded++ })
				c.Request = observability.Bind(c.Request, o)
				firstReq, _ := http.NewRequest("POST", srv.URL, strings.NewReader(string(body)))
				o.Request(firstReq)
				o.Response(200)
				reasoning := map[string]interface{}{"id": "reason", "type": "reasoning", "encrypted_content": "PRIVATE-ENCRYPTED", "summary": []interface{}{map[string]interface{}{"type": "summary_text", "text": "thinking"}}, "status": "completed", "role": "assistant", "content": []interface{}{map[string]interface{}{"type": "output_text", "text": "thinking"}}}
				stream := formatResponsesFoldSSE(map[string]interface{}{"type": "response.output_text.delta", "delta": "answer"}) + formatResponsesFoldSSE(map[string]interface{}{"type": "response.created", "response": map[string]interface{}{"id": "resp"}}) + formatResponsesFoldSSE(map[string]interface{}{"type": "response.output_item.added", "output_index": 0, "item": reasoning}) + formatResponsesFoldSSE(map[string]interface{}{"type": "response.output_item.done", "output_index": 0, "item": reasoning}) + formatResponsesFoldSSE(map[string]interface{}{"type": "response.completed", "response": map[string]interface{}{"id": "resp", "output": []interface{}{reasoning}, "usage": map[string]interface{}{"input_tokens": 1, "output_tokens": 518, "output_tokens_details": map[string]interface{}{"reasoning_tokens": 516}}, "status": "completed"}})
				first := responsesFoldTestResp(stream)
				_, err := handleFoldedResponsesStreamSuccess(c, first, &providers.ResponsesProvider{}, &config.UpstreamConfig{BaseURL: srv.URL, ServiceType: "responses"}, "test-key", &config.EnvConfig{PayloadCaptureMode: mode}, nil, &types.ResponsesRequest{}, body)
				if !errors.Is(err, common.ErrStreamPostCommitIncomplete) {
					t.Fatalf("expected post-commit incomplete outcome, got %v", err)
				}
				o.Finish("success", false, c.Writer.Written(), recorder.Body.Len())
				s := o.Snapshot()
				requestsMu.Lock()
				gotRequests := requests
				requestsMu.Unlock()
				if gotRequests != 1 || s.TransportTries != 1 || recorded != 1 {
					t.Fatalf("missing real continuation or failed recording: requests=%d recorded=%d summary=%+v", gotRequests, recorded, s)
				}
				if s.Outcome == "success" || !s.SyntheticFailure || s.EventCounts["response.completed"] != 1 || s.EventCounts["response.incomplete"] != 0 || s.Terminal != "response.incomplete" {
					t.Fatalf("synthetic result corrupted raw observations: %+v", s)
				}
				if s.ContentLength != int64(len(body)) || s.GetBodyReplayBytes != len(body) {
					t.Fatalf("continuation overwrote first request metadata: %+v", s)
				}
				if failure == "http500" && (s.UpstreamStatus != 500 || s.FirstUpstreamStatus != 200) {
					t.Fatalf("lost HTTP failure: %+v", s)
				}
				if strings.Count(recorder.Body.String(), `"type":"response.incomplete"`) != 1 {
					t.Fatalf("missing client incomplete: %s", recorder.Body.String())
				}
				data, _ := observability.MarshalSummary(s)
				if strings.Contains(string(data), "PRIVATE") {
					t.Fatalf("payload leak: %s", data)
				}
				_ = common.PayloadObserver(c)
			})
		}
	}
}
