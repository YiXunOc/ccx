package chat

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/rawarchive"
)

func TestRawArchiveChatFourBoundaries(t *testing.T) {
	for _, upstreamType := range []string{"openai", "responses"} {
		t.Run(upstreamType, func(t *testing.T) {
			frames := []string{
				`{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"lookup"}}]}}]}`,
				`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":\"北"}}]}}]}`,
				`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"京\"}"}}]}}]}`,
				`{"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
				`[DONE]`,
			}
			upstreamBody := "data: " + strings.Join(frames, "\r\n\r\ndata: ") + "\r\n\r\n"
			if upstreamType == "responses" {
				upstreamBody = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"output\":[]}}\n\n"
			}
			sent := make(chan []byte, 2)
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				sent <- b
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, upstreamBody)
			}))
			defer up.Close()
			dir := filepath.Join(t.TempDir(), "archive")
			store, err := rawarchive.Open(rawarchive.Options{Directory: dir, Protocols: "chat"})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close(context.Background())
			route := config.UpstreamConfig{Name: "archive", BaseURL: up.URL, APIKeys: []string{"fixture"}, ServiceType: upstreamType, Status: "active"}
			router := newChatTestRouter(t, route, store)
			var compressed bytes.Buffer
			zw := gzip.NewWriter(&compressed)
			_, _ = io.WriteString(zw, `{ "model":"fixture", "messages":[{"role":"user","content":"hi"}], "stream":true }`)
			_ = zw.Close()
			req := httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(compressed.Bytes()))
			req.Header.Set("Content-Encoding", "gzip")
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer secret-key")
			out := httptest.NewRecorder()
			router.ServeHTTP(out, req)
			wantOutput := "hello"
			if upstreamType == "openai" {
				wantOutput = `"arguments"`
			}
			if out.Code != 200 || !strings.Contains(out.Body.String(), wantOutput) {
				t.Fatalf("status=%d body=%s", out.Code, out.Body)
			}
			var wire []byte
			select {
			case wire = <-sent:
			default:
				t.Fatal("no upstream send")
			}
			if len(sent) != 0 {
				t.Fatal("unexpected duplicate sends")
			}
			if err := store.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
			expected := map[string][]byte{rawarchive.ClientRequest: compressed.Bytes(), rawarchive.ClientResponse: out.Body.Bytes(), rawarchive.UpstreamRequest: wire, rawarchive.UpstreamResponse: []byte(upstreamBody)}
			var correlation, attempt, transport string
			for _, f := range files {
				raw, err := os.ReadFile(f)
				if err != nil {
					t.Fatal(err)
				}
				var m rawarchive.Manifest
				if err = json.Unmarshal(raw, &m); err != nil {
					t.Fatal(err)
				}
				want, ok := expected[m.Boundary]
				if !ok || !m.Complete {
					t.Fatalf("unexpected record: %+v", m)
				}
				delete(expected, m.Boundary)
				actual, err := os.ReadFile(filepath.Join(dir, m.Body))
				if err != nil || !bytes.Equal(actual, want) {
					t.Fatalf("boundary=%s archived=%q want=%q err=%v", m.Boundary, actual, want, err)
				}
				if correlation == "" {
					correlation = m.CorrelationID
				}
				if correlation == "" || m.CorrelationID != correlation {
					t.Fatalf("incorrect correlation: %+v", m)
				}
				if strings.HasPrefix(m.Boundary, "upstream_") {
					if attempt == "" {
						attempt, transport = m.AttemptID, m.TransportID
					}
					if attempt == "" || transport == "" || m.AttemptID != attempt || m.TransportID != transport {
						t.Fatalf("incorrect upstream IDs: %+v", m)
					}
				}
			}
			if len(expected) != 0 {
				t.Fatalf("missing boundaries: %v", expected)
			}
		})
	}
}
