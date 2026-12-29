package common_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/chat"
	"github.com/BenedictKing/ccx/internal/handlers/gemini"
	"github.com/BenedictKing/ccx/internal/handlers/images"
	"github.com/BenedictKing/ccx/internal/handlers/messages"
	"github.com/BenedictKing/ccx/internal/handlers/vectors"
	"github.com/gin-gonic/gin"
)

func TestManualMappingWireContractAcrossProtocols(t *testing.T) {
	for _, protocol := range []string{"messages", "chat", "gemini", "images_json", "images_multipart", "vectors"} {
		for _, mapping := range []string{"none", "channel", "key"} {
			t.Run(fmt.Sprintf("%s/mapping=%s", protocol, mapping), func(t *testing.T) {
				const original, target = "fixture-original", "fixture-target"
				want := original
				if mapping != "none" {
					want = target
				}
				type outbound struct {
					model, path, query string
					image              []byte
				}
				received := make(chan outbound, 1)
				up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					got := outbound{path: r.URL.Path, query: r.URL.RawQuery}
					if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/") {
						if err := r.ParseMultipartForm(1 << 20); err != nil {
							t.Error(err)
						}
						defer r.MultipartForm.RemoveAll()
						got.model = r.FormValue("model")
						f, _, err := r.FormFile("image")
						if err != nil {
							t.Error(err)
						} else {
							got.image, _ = io.ReadAll(f)
							f.Close()
						}
					} else {
						var payload struct {
							Model string `json:"model"`
						}
						if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
							t.Error(err)
						}
						got.model = payload.Model
					}
					received <- got
					w.Header().Set("Content-Type", "application/json")
					switch protocol {
					case "messages":
						fmt.Fprint(w, `{"id":"msg_fixture","type":"message","role":"assistant","model":"fixture-target","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
					case "chat":
						fmt.Fprint(w, `{"id":"chat_fixture","object":"chat.completion","model":"fixture-target","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
					case "gemini":
						fmt.Fprint(w, `{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP","index":0}]}`)
					case "vectors":
						fmt.Fprint(w, `{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1,0.2]}],"usage":{"prompt_tokens":1,"total_tokens":1}}`)
					default:
						fmt.Fprint(w, `{"created":1,"data":[{"b64_json":"aW1hZ2U="}]}`)
					}
				}))
				defer up.Close()
				u := config.UpstreamConfig{Name: "contract", ChannelUID: "ch_contract", BaseURL: up.URL, APIKeys: []string{"fixture-key"}, Status: "active", SupportedModels: []string{original}}
				switch mapping {
				case "channel":
					u.ModelMapping = map[string]string{original: target, target: "must-not-chain"}
				case "key":
					u.ModelMapping = map[string]string{original: "channel-default", target: "must-not-chain"}
					u.APIKeyConfigs = []config.APIKeyConfig{{Key: "fixture-key", ModelMapping: map[string]string{original: target}, AvailableModels: []string{target}}}
				}
				cfg := config.Config{}
				switch protocol {
				case "messages":
					u.ServiceType = "claude"
					cfg.Upstream = []config.UpstreamConfig{u}
				case "chat":
					u.ServiceType = "openai"
					cfg.ChatUpstream = []config.UpstreamConfig{u}
				case "gemini":
					u.ServiceType = "gemini"
					cfg.GeminiUpstream = []config.UpstreamConfig{u}
				case "vectors":
					u.ServiceType = "openai"
					cfg.VectorsUpstream = []config.UpstreamConfig{u}
				default:
					u.ServiceType = "openai"
					cfg.ImagesUpstream = []config.UpstreamConfig{u}
				}
				env := newAffinityTestEnv(t, cfg)
				defer env.cleanup()
				defer env.scheduler.GetVectorsMetricsManager().Stop()
				cm := env.scheduler.GetConfigManager()
				ec := &config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}
				mux := gin.New()
				path := ""
				body := `{"model":"fixture-original","stream":false,"messages":[{"role":"user","content":"hi"}],"max_tokens":16}`
				switch protocol {
				case "messages":
					path = "/v1/messages"
					mux.POST(path, messages.Handler(ec, cm, env.scheduler))
				case "chat":
					path = "/v1/chat/completions"
					mux.POST(path, chat.Handler(ec, cm, env.scheduler))
				case "gemini":
					path = "/v1beta/models/" + original + ":generateContent"
					body = `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`
					mux.POST("/v1beta/models/*modelAction", gemini.Handler(ec, cm, env.scheduler))
				case "vectors":
					path = "/v1/embeddings"
					body = `{"model":"fixture-original","input":"hello"}`
					mux.POST(path, vectors.Handler(ec, cm, env.scheduler))
				default:
					path = "/v1/images/generations"
					body = `{"model":"fixture-original","prompt":"hello"}`
					if protocol == "images_multipart" {
						path = "/v1/images/edits"
					}
					mux.POST(path, images.Handler(ec, cm, env.scheduler))
				}
				var input bytes.Buffer
				contentType := "application/json"
				image := []byte{0, 1, 255, 42, 10, 13}
				if protocol == "images_multipart" {
					writer := multipart.NewWriter(&input)
					_ = writer.WriteField("model", original)
					_ = writer.WriteField("prompt", "hello")
					f, _ := writer.CreateFormFile("image", "fixture.png")
					_, _ = f.Write(image)
					_ = writer.Close()
					contentType = writer.FormDataContentType()
				} else {
					input.WriteString(body)
				}
				req := httptest.NewRequest(http.MethodPost, path, &input)
				req.Header.Set("Content-Type", contentType)
				req.Header.Set("X-API-Key", "fixture-proxy")
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, req)
				if w.Code != 200 {
					t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
				}
				select {
				case got := <-received:
					if protocol == "gemini" {
						if got.path != "/v1beta/models/"+want+":generateContent" || got.model != "" {
							t.Fatalf("Gemini actual=%+v want=%s", got, want)
						}
					} else if got.model != want {
						t.Fatalf("wire=%s want=%s", got.model, want)
					}
					if protocol == "images_multipart" && !bytes.Equal(got.image, image) {
						t.Fatalf("image changed: %v", got.image)
					}
				default:
					t.Fatal("no actual upstream request")
				}
				mappingHeader := "manual_mapping"
				if mapping == "key" {
					mappingHeader = "key_model_mapping"
				}
				if mapping != "none" && (w.Header().Get("X-CCX-Mapping-Source") != mappingHeader || w.Header().Get("X-CCX-Original-Model") != original || w.Header().Get("X-CCX-Mapped-Model") != target) {
					t.Fatalf("mapping audit headers=%v", w.Header())
				}
			})
		}
	}
}
