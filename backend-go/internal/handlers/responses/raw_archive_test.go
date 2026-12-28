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
	dir := filepath.Join(t.TempDir(), "archive")
	store, err := rawarchive.Open(rawarchive.Options{Directory: dir, Protocols: "responses.websocket"})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	r := gin.New()
	done := make(chan struct{})
	handler := WebSocketHandlerWithRequestLog(env, cm, session.NewSessionManager(time.Hour, 100, 100000), scheduler, nil, store)
	r.GET("/v1/responses", func(c *gin.Context) { defer close(done); handler(c) })
	server := httptest.NewServer(r)
	defer server.Close()
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", http.Header{"X-Api-Key": []string{"secret-key"}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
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
	_ = c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("proxy handler did not return")
	}
	if err = store.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	manifests, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	ids := map[string]bool{}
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
		ids[m.CorrelationID] = true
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
	if len(ids) != 1 || len(expected) != 0 || len(upstream) != 2 {
		t.Fatalf("ids=%v missing=%v upstream=%v", ids, expected, upstream)
	}
}
