package responses

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/logger"
	"github.com/BenedictKing/ccx/internal/rawarchive"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

func TestRawArchiveWebSocketUsesClientMessagesNotBridge(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_ok\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"hello\"}]}]}}\n\n")
	}))
	defer up.Close()
	sink, _, env, cm, scheduler := newFailedResponsesFixture(t, up.URL)
	defer sink.Close(context.Background())
	logDir := t.TempDir()
	dir := filepath.Join(logDir, logger.RequestArchiveDirectory)
	collection := logger.NewRequestLogCollection(logDir, "app.log")
	defer collection.Close(context.Background())
	r := gin.New()
	done := make(chan struct{})
	handler := WebSocketHandlerWithLogCollection(env, cm, session.NewSessionManager(time.Hour, 100, 100000), scheduler, collection)
	r.GET("/v1/responses", func(c *gin.Context) { defer close(done); handler(c) })
	server := httptest.NewServer(r)
	defer server.Close()
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", http.Header{"X-Api-Key": []string{"secret-key"}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	warmup := func(marker string) {
		t.Helper()
		if err := c.WriteJSON(map[string]any{"type": "response.create", "model": "gpt-5", "generate": false, "input": marker}); err != nil {
			t.Fatal(err)
		}
		_ = readWebSocketJSONUntilType(t, c, "response.completed")
	}
	warmup("disabled-before")
	if err := collection.SetEnabled(true, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteMessage(websocket.TextMessage, []byte(` { "type":"invalid-fixture" } `)); err != nil {
		t.Fatal(err)
	}
	_ = readWebSocketJSONUntilType(t, c, "error")
	warmup("enabled-warmup")
	input := []byte(" { \"type\":\"response.create\", \"model\":\"gpt-5\", \"input\":\"fixture\" }  ")
	if err = c.WriteMessage(websocket.TextMessage, input); err != nil {
		t.Fatal(err)
	}
	expected := map[uint64][]byte{1: input}
	seq := uint64(1)
	for {
		kind, p, e := c.ReadMessage()
		if e != nil {
			t.Fatal(e)
		}
		if kind != websocket.TextMessage {
			t.Fatalf("kind=%d", kind)
		}
		seq++
		expected[seq] = p
		if bytes.Contains(p, []byte(`"response.completed"`)) {
			break
		}
	}
	if err := collection.SetEnabled(false, nil); err != nil {
		t.Fatal(err)
	}
	warmup("disabled-after")
	_ = c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("proxy handler did not return")
	}
	if err = collection.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	manifests, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	data, err := os.ReadFile(filepath.Join(logDir, "request-logs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected invalid, warmup and upstream rows, got %d", len(lines))
	}
	ids := map[string]int{}
	var upstreamID string
	for i, line := range lines {
		var row struct {
			ID  string `json:"correlation_id"`
			Raw bool   `json:"raw_archive"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil || row.ID == "" || !row.Raw {
			t.Fatalf("bad index %s (%v)", line, err)
		}
		if _, exists := ids[row.ID]; exists {
			t.Fatal("reused message correlation")
		}
		ids[row.ID] = 0
		if i == 2 {
			upstreamID = row.ID
		}
	}
	upstream := map[string]bool{}
	for _, p := range manifests {
		raw, e := os.ReadFile(p)
		if e != nil {
			t.Fatal(e)
		}
		var m rawarchive.Manifest
		if e = json.Unmarshal(raw, &m); e != nil {
			t.Fatal(e)
		}
		if !m.Complete {
			t.Fatalf("incomplete: %+v", m)
		}
		if _, ok := ids[m.CorrelationID]; !ok {
			t.Fatalf("archive without index: %+v", m)
		}
		ids[m.CorrelationID]++
		if m.CorrelationID != upstreamID {
			if m.MessageSequence == 0 || (m.Boundary != rawarchive.ClientRequest && m.Boundary != rawarchive.ClientResponse) {
				t.Fatalf("local message recorded artificial upstream: %+v", m)
			}
			continue
		}
		if m.MessageSequence == 0 {
			if m.Boundary != rawarchive.UpstreamRequest && m.Boundary != rawarchive.UpstreamResponse {
				t.Fatalf("bridge leaked: %+v", m)
			}
			upstream[m.Boundary] = true
			continue
		}
		b, e := os.ReadFile(filepath.Join(dir, m.Body))
		want, ok := expected[m.MessageSequence]
		if e != nil || !ok || !bytes.Equal(b, want) {
			t.Fatalf("message %d differs: %q vs %q (%v)", m.MessageSequence, b, want, e)
		}
		delete(expected, m.MessageSequence)
	}
	for id, count := range ids {
		if count < 2 {
			t.Fatalf("missing client boundaries for %s", id)
		}
	}
	if len(expected) != 0 || len(upstream) != 2 {
		t.Fatalf("ids=%v missing=%v upstream=%v", ids, expected, upstream)
	}
}
