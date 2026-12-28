package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/alpha"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/handlers/gemini"
	"github.com/BenedictKing/ccx/internal/handlers/images"
	"github.com/BenedictKing/ccx/internal/handlers/messages"
	"github.com/BenedictKing/ccx/internal/handlers/responses"
	"github.com/BenedictKing/ccx/internal/handlers/vectors"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/rawarchive"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/gin-gonic/gin"
)

func TestRawArchiveProxyRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var binary bytes.Buffer
	form := multipart.NewWriter(&binary)
	_ = form.WriteField("model", "gpt-image-1")
	_ = form.WriteField("prompt", "fixture")
	image, err := form.CreateFormFile("image", "fixture.png")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = image.Write([]byte{0x89, 'P', 'N', 'G', 13, 10, 0, 255})
	if err = form.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		protocol, path, method, body, out, service string
		sends                                      bool
	}{
		{"messages", "/v1/messages", "POST", ` {"model":"fixture","max_tokens":32,"messages":[{"role":"user","content":"hi"}]} `, `{"id":"msg_1","type":"message","role":"assistant","model":"fixture","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn"}`, "claude", true},
		{"gemini", "/v1beta/models/fixture:generateContent", "POST", `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`, `{"candidates":[{"content":{"role":"model","parts":[{"text":"hi"}]},"finishReason":"STOP"}]}`, "gemini", true},
		{"images", "/v1/images/edits", "POST", binary.String(), ` {"data":[{"b64_json":"AAE="}]} `, "openai", true},
		{"vectors", "/v1/embeddings", "POST", ` {"model":"fixture","input":"hello"} `, ` {"data":[{"embedding":[0.1],"index":0}]} `, "openai", true},
		{"alpha", "/v1/alpha/notes/v2/write_file", "POST", ` {"input":"fixture"} `, ` {"ok":true} `, "responses", true},
		{"responses.compact", "/v1/responses/compact", "POST", ` {"model":"fixture","input":"hello"} `, `{"id":"ok","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"summary"}]}]}`, "responses", true},
		{"models", "/v1/models", "GET", "", ` {"object":"list","data":[{"id":"fixture","object":"model"}]} `, "claude", true},
		{"messages.count_tokens", "/v1/messages/count_tokens", "POST", ` {"model":"fixture","messages":[{"role":"user","content":"hi"}]} `, "", "", false},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			outbound := make(chan []byte, 8)
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				outbound <- b
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.out)
			}))
			defer up.Close()
			u := []config.UpstreamConfig{{Name: "fixture", BaseURL: up.URL, ServiceType: tc.service, APIKeys: []string{"fixture"}, Status: "active"}}
			cfg := config.Config{}
			switch tc.protocol {
			case "messages", "models":
				cfg.Upstream = u
			case "gemini":
				cfg.GeminiUpstream = u
			case "images":
				cfg.ImagesUpstream = u
			case "vectors":
				cfg.VectorsUpstream = u
			case "alpha", "responses.compact":
				cfg.ResponsesUpstream = u
			}
			tmp := t.TempDir()
			f := filepath.Join(tmp, "config.json")
			payload, e := json.Marshal(cfg)
			if e != nil {
				t.Fatal(e)
			}
			if e = os.WriteFile(f, payload, 0600); e != nil {
				t.Fatal(e)
			}
			cm, e := config.NewConfigManager(f, "")
			if e != nil {
				t.Fatal(e)
			}
			defer cm.Close()
			ms := []*metrics.MetricsManager{metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager(), metrics.NewMetricsManager()}
			for _, m := range ms {
				defer m.Stop()
			}
			aff := session.NewTraceAffinityManager()
			defer aff.Stop()
			sch := scheduler.NewChannelScheduler(cm, ms[0], ms[1], ms[2], ms[3], ms[4], aff, nil)
			env := &config.EnvConfig{ProxyAccessKey: "fixture", MaxRequestBodySize: 1 << 20}
			var h gin.HandlerFunc
			switch tc.protocol {
			case "messages":
				h = messages.Handler(env, cm, sch)
			case "gemini":
				h = gemini.Handler(env, cm, sch)
			case "images":
				h = images.Handler(env, cm, sch)
			case "vectors":
				h = vectors.Handler(env, cm, sch)
			case "alpha":
				h = alpha.Handler(env, cm, sch)
			case "responses.compact":
				h = responses.CompactHandler(env, cm, nil, sch)
			case "models":
				h = messages.ModelsHandler(env, cm, sch)
			case "messages.count_tokens":
				h = messages.CountTokensHandler(env, cm, sch)
			}
			dir := filepath.Join(tmp, "archive")
			archive, e := rawarchive.Open(rawarchive.Options{Directory: dir, Protocols: tc.protocol})
			if e != nil {
				t.Fatal(e)
			}
			defer archive.Close(context.Background())
			r := gin.New()
			route := tc.path
			if tc.protocol == "gemini" {
				route = "/v1beta/models/*modelAction"
			}
			r.Handle(tc.method, route, common.WithRawArchive(archive, tc.protocol, h))
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("X-Api-Key", "fixture")
			req.Header.Set("Content-Type", "application/json")
			if tc.protocol == "images" {
				req.Header.Set("Content-Type", form.FormDataContentType())
			}
			response := httptest.NewRecorder()
			r.ServeHTTP(response, req)
			if response.Code != 200 {
				t.Fatalf("status=%d body=%s", response.Code, response.Body)
			}
			want := map[string][]byte{rawarchive.ClientRequest: []byte(tc.body), rawarchive.ClientResponse: response.Body.Bytes()}
			if tc.sends {
				select {
				case b := <-outbound:
					want[rawarchive.UpstreamRequest] = b
				default:
					t.Fatal("upstream was not called")
				}
				want[rawarchive.UpstreamResponse] = []byte(tc.out)
			}
			if len(outbound) != 0 {
				t.Fatalf("unexpected upstream sends=%d", len(outbound))
			}
			if e = archive.Close(context.Background()); e != nil {
				t.Fatal(e)
			}
			manifests, _ := filepath.Glob(filepath.Join(dir, "*.json"))
			var correlation string
			for _, p := range manifests {
				raw, e := os.ReadFile(p)
				if e != nil {
					t.Fatal(e)
				}
				var m rawarchive.Manifest
				if e = json.Unmarshal(raw, &m); e != nil {
					t.Fatal(e)
				}
				expected, ok := want[m.Boundary]
				if !ok || !m.Complete {
					t.Fatalf("unexpected record: %+v", m)
				}
				delete(want, m.Boundary)
				if correlation == "" {
					correlation = m.CorrelationID
				}
				if correlation == "" || m.CorrelationID != correlation {
					t.Fatalf("wrong correlation: %+v", m)
				}
				var got []byte
				if m.Body != "" {
					got, e = os.ReadFile(filepath.Join(dir, m.Body))
				}
				if e != nil || !bytes.Equal(got, expected) {
					t.Fatalf("boundary=%s got=%q want=%q err=%v", m.Boundary, got, expected, e)
				}
			}
			if len(want) != 0 {
				t.Fatalf("missing boundaries: %v", want)
			}
		})
	}
}
