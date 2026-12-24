package common

import (
	"bytes"
	"context"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
)

func TestSendRequestWithLifecycleTraceRejectsLateModelChangeBeforeTransport(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	req := newModelConstraintTestRequest(t, context.Background(), server.URL+"/v1/responses", `{"model":"Original"}`)
	req = WithRequestModelConstraint(req, "Original")
	if err := ValidateRequestModelConstraint(req); err != nil {
		t.Fatalf("preflight: %v", err)
	}
	const rewritten = `{"model":"Alias"}`
	req.Body = io.NopCloser(strings.NewReader(rewritten))
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(rewritten)), nil }
	req.ContentLength = int64(len(rewritten))

	var connected atomic.Bool
	resp, err := SendRequestWithLifecycleTrace(req, &config.UpstreamConfig{}, &config.EnvConfig{RequestTimeout: 1000}, false, "Responses", &RequestLifecycleTrace{
		OnConnected: func() { connected.Store(true) },
	})
	if resp != nil {
		resp.Body.Close()
	}
	if !errors.Is(err, ErrRequestModelMismatch) || calls.Load() != 0 || connected.Load() {
		t.Fatalf("send = %v, transport requests = %d, connected = %v", err, calls.Load(), connected.Load())
	}
}

func TestModelConstraintRejectsBodyWithStaleGetBodyBeforeHTTP(t *testing.T) {
	for _, preflight := range []bool{false, true} {
		t.Run(map[bool]string{false: "initial", true: "replaced after preflight"}[preflight], func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			}))
			defer server.Close()
			req := WithRequestModelConstraint(newModelConstraintTestRequest(t, context.Background(), server.URL+"/v1/responses", `{"model":"Allowed"}`), "Allowed")
			if preflight {
				assertModelConstraintResult(t, ValidateRequestModelConstraint(req), false)
			}
			const forbidden = `{"model":"Blocked"}`
			req.Body = io.NopCloser(strings.NewReader(forbidden))
			req.ContentLength = int64(len(forbidden))
			resp, err := SendRequest(req, &config.UpstreamConfig{}, &config.EnvConfig{RequestTimeout: 1000}, false, "Responses")
			if resp != nil {
				resp.Body.Close()
			}
			defer req.Body.Close()
			if !errors.Is(err, ErrRequestModelMismatch) || calls.Load() != 0 {
				t.Fatalf("send error = %v, HTTP requests = %d, want mismatch and zero requests", err, calls.Load())
			}
		})
	}
}

func TestModelConstraintChecksRedirectedGeminiModel(t *testing.T) {
	var redirected atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "Original:") {
			w.Header().Set("Location", "/v1beta/models/Replacement:generateContent")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		redirected.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	req := newModelConstraintTestRequest(t, context.Background(), server.URL+"/v1beta/models/Original:generateContent", `{"contents":[]}`)
	req = WithRequestModelConstraint(req, "Original")
	resp, err := SendRequest(req, &config.UpstreamConfig{}, &config.EnvConfig{RequestTimeout: 1000}, false, "Gemini")
	if resp != nil {
		resp.Body.Close()
	}
	if !errors.Is(err, ErrRequestModelMismatch) || redirected.Load() != 0 {
		t.Fatalf("redirect err=%v sent=%d", err, redirected.Load())
	}
}

func TestValidateRequestModelConstraintJSON(t *testing.T) {
	for _, tc := range []struct {
		name, body, expected string
		reject               bool
	}{
		{"exact", `{"model":"Provider/Model","input":{"model":"other"}}`, "Provider/Model", false},
		{"manual target", `{"model":"Manual-Target"}`, "Manual-Target", false},
		{"alias", `{"model":"Provider/Model-latest"}`, "Provider/Model", true},
		{"case", `{"model":"provider/model"}`, "Provider/Model", true},
		{"whitespace", `{"model":" Provider/Model"}`, "Provider/Model", true},
		{"missing", `{"input":{"model":"Provider/Model"}}`, "Provider/Model", true},
		{"wrong type", `{"model":null}`, "Provider/Model", true},
		{"malformed", `{"model":"Provider/Model","input":[}`, "Provider/Model", true},
		{"trailing", `{"model":"Provider/Model"} {}`, "Provider/Model", true},
		{"duplicate", `{"model":"other","mo\u0064el":"Provider/Model"}`, "Provider/Model", true},
		{"ambiguous key casing", `{"model":"Provider/Model","MODEL":"other"}`, "Provider/Model", true},
		{"bound empty expected", `{"model":""}`, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := ContextWithRequestModelConstraint(context.Background(), tc.expected)
			req := newModelConstraintTestRequest(t, ctx, "https://example.invalid/v1/responses", tc.body)
			req.Header.Set("Content-Type", "application/json; charset=utf-8")
			assertModelConstraintResult(t, ValidateRequestModelConstraint(req), tc.reject)
		})
	}

	req, err := http.NewRequest(http.MethodGet, "https://example.invalid/v1/models", nil)
	if err != nil {
		t.Fatal(err)
	}
	assertModelConstraintResult(t, ValidateRequestModelConstraint(req), false)
	assertModelConstraintResult(t, ValidateRequestModelConstraint(WithRequestModelConstraint(req, "Model")), true)
}

func TestValidateRequestModelConstraintGeminiURL(t *testing.T) {
	for _, tc := range []struct {
		name, path, body, expected string
		reject                     bool
	}{
		{"plain", "/v1beta/models/Gemini-Pro:generateContent", `{}`, "Gemini-Pro", false},
		{"escaped segment", "/custom/v1beta/models/Provider%2FGemini%2BPro%3A2026:streamGenerateContent?alt=sse", `{}`, "Provider/Gemini+Pro:2026", false},
		{"escaped action", "/v1beta/models/Model%3AgenerateContent", `{}`, "Model", false},
		{"escape once", "/v1beta/models/Provider%252FGemini:generateContent", `{}`, "Provider%2FGemini", false},
		{"url wins", "/v1beta/models/Other:generateContent", `{"model":"Model"}`, "Model", true},
		{"empty url model", "/v1beta/models/:generateContent", `{"model":"Model"}`, "Model", true},
		{"not terminal", "/models/not-a-model:generateContent/v1/responses", `{"model":"Model"}`, "Model", false},
		{"not action", "/v1/models/not-a-model:generateContentExtra", `{"model":"Model"}`, "Model", false},
		{"not collection", "/v1/my-models/Other:generateContent", `{"model":"Model"}`, "Model", false},
		{"query only", "/v1/responses?url=/models/Other:generateContent", `{"model":"Model"}`, "Model", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := newModelConstraintTestRequest(t, context.Background(), "https://example.invalid"+tc.path, tc.body)
			assertModelConstraintResult(t, ValidateRequestModelConstraint(WithRequestModelConstraint(req, tc.expected)), tc.reject)
		})
	}
}

func TestValidateRequestModelConstraintPreservesRequestBody(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		replayable bool
		reject     bool
	}{
		{"valid clone", `{"model":"Original"}`, true, false},
		{"valid fallback", `{"model":"Original"}`, false, false},
		{"invalid clone", `{"model":"Original"`, true, true},
		{"invalid fallback", `{"model":"Original"`, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := newModelConstraintTestRequest(t, context.Background(), "https://example.invalid/v1/responses", tc.body)
			if !tc.replayable {
				req.GetBody = nil
			}
			originalLength := req.ContentLength
			req = WithRequestModelConstraint(req, "Original")
			assertModelConstraintResult(t, ValidateRequestModelConstraint(req), tc.reject)
			bufferedBody := req.Body
			assertModelConstraintResult(t, ValidateRequestModelConstraint(req), tc.reject)
			if req.Body != bufferedBody {
				t.Fatal("repeated validation replaced the cached body")
			}
			if req.ContentLength != originalLength || (req.GetBody != nil) != tc.replayable {
				t.Fatal("body metadata changed")
			}
			if tc.replayable {
				clone, err := req.GetBody()
				if err != nil {
					t.Fatal(err)
				}
				defer clone.Close()
				if got, err := io.ReadAll(clone); err != nil || string(got) != tc.body {
					t.Fatalf("replayed body = %q, err = %v", got, err)
				}
			}
			if got, err := io.ReadAll(req.Body); err != nil || string(got) != tc.body {
				t.Fatalf("live body = %q, err = %v", got, err)
			}
		})
	}
}

func TestValidateRequestModelConstraintMultipart(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		models                           []string
		fileNamedModel, truncate, reject bool
	}{
		{name: "large file before model", models: []string{"Image-Model"}},
		{name: "mismatch", models: []string{"image-model"}, reject: true},
		{name: "duplicate", models: []string{"Image-Model", "other"}, reject: true},
		{name: "missing", reject: true},
		{name: "file is not a model field", fileNamedModel: true, reject: true},
		{name: "truncated", models: []string{"Image-Model"}, truncate: true, reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var body bytes.Buffer
			writer := multipart.NewWriter(&body)
			fileField := "image"
			if tc.fileNamedModel {
				fileField = "model"
			}
			file, err := writer.CreateFormFile(fileField, "upload.png")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(file, strings.Repeat("\x00\xff", 1<<20)); err != nil {
				t.Fatal(err)
			}
			for _, model := range tc.models {
				if err := writer.WriteField("model", model); err != nil {
					t.Fatal(err)
				}
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			if tc.truncate {
				body.Truncate(body.Len() - len(writer.Boundary()))
			}
			req, err := http.NewRequest(http.MethodPost, "https://example.invalid/v1/images/edits", bytes.NewReader(body.Bytes()))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", writer.FormDataContentType())
			req = WithRequestModelConstraint(req, "Image-Model")
			original := &trackedModelConstraintBody{reader: req.Body}
			req.Body = original
			assertModelConstraintResult(t, ValidateRequestModelConstraint(req), tc.reject)
			cachedBody, reads := req.Body, original.reads
			assertModelConstraintResult(t, ValidateRequestModelConstraint(req), tc.reject)
			if req.Body != cachedBody || original.reads != reads {
				t.Fatal("multipart body was buffered again")
			}
			if req.ContentLength != int64(body.Len()) || req.GetBody == nil {
				t.Fatal("multipart body metadata changed")
			}
			clone, err := req.GetBody()
			if err != nil {
				t.Fatal(err)
			}
			if got, err := io.ReadAll(clone); err != nil || !bytes.Equal(got, body.Bytes()) {
				t.Fatalf("multipart replay changed: length = %d, err = %v", len(got), err)
			}
			clone.Close()
			if original.closes != 0 {
				t.Fatal("multipart validation or replay closed the live body")
			}
			if got, err := io.ReadAll(req.Body); err != nil || !bytes.Equal(got, body.Bytes()) {
				t.Fatalf("multipart body changed: length = %d, err = %v", len(got), err)
			}
			if err := req.Body.Close(); err != nil || original.closes != 1 {
				t.Fatalf("multipart close error = %v, original closes = %d", err, original.closes)
			}
		})
	}
}

func TestModelConstraintNormalizesGetBodyAcrossRedirects(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		for _, replayMode := range []string{"wrong bytes", "error", "nil", "one shot"} {
			t.Run(http.StatusText(status)+"/"+replayMode, func(t *testing.T) {
				const payload = `{"model":"Allowed","input":"verified bytes"}`
				var calls, staleCalls atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					body, err := io.ReadAll(r.Body)
					if err != nil || string(body) != payload {
						t.Errorf("wire body = %q, error = %v", body, err)
					}
					switch r.URL.Path {
					case "/start":
						w.Header().Set("Location", "/middle")
						w.WriteHeader(status)
					case "/middle":
						w.Header().Set("Location", "/end")
						w.WriteHeader(status)
					default:
						w.WriteHeader(http.StatusNoContent)
					}
				}))
				defer server.Close()
				req := WithRequestModelConstraint(newModelConstraintTestRequest(t, context.Background(), server.URL+"/start", payload), "Allowed")
				req.GetBody = func() (io.ReadCloser, error) {
					staleCalls.Add(1)
					switch replayMode {
					case "error":
						return nil, errors.New("stale replay error")
					case "nil":
						return nil, nil
					default:
						return io.NopCloser(strings.NewReader(`{"model":"Blocked"}`)), nil
					}
				}
				if replayMode == "one shot" {
					req.GetBody = nil
				}
				resp, err := SendRequest(req, &config.UpstreamConfig{}, &config.EnvConfig{RequestTimeout: 1000}, false, "Responses")
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				wantStatus, wantCalls := http.StatusNoContent, int32(3)
				if replayMode == "one shot" {
					wantStatus, wantCalls = status, 1
					if req.GetBody != nil {
						t.Fatal("one-shot request became replayable")
					}
				}
				if resp.StatusCode != wantStatus || calls.Load() != wantCalls || staleCalls.Load() != 0 {
					t.Fatalf("status=%d, requests=%d, stale GetBody calls=%d", resp.StatusCode, calls.Load(), staleCalls.Load())
				}
			})
		}
	}
}

type trackedModelConstraintBody struct {
	reader io.Reader
	reads  int
	closes int
}

func (b *trackedModelConstraintBody) Read(p []byte) (int, error) {
	b.reads++
	return b.reader.Read(p)
}

func (b *trackedModelConstraintBody) Close() error {
	b.closes++
	return nil
}

type failingModelConstraintReader struct {
	failed bool
}

func (r *failingModelConstraintReader) Read(p []byte) (int, error) {
	if !r.failed {
		r.failed = true
		return copy(p, `{"model":`), errors.New("body read failure")
	}
	return 0, io.EOF
}

func TestModelConstraintBodyCloseOwnership(t *testing.T) {
	for _, replayable := range []bool{false, true} {
		for _, mode := range []string{"valid", "mismatch", "read error"} {
			t.Run(map[bool]string{false: "one shot", true: "replayable"}[replayable]+"/"+mode, func(t *testing.T) {
				payload := `{"model":"Allowed"}`
				if mode == "mismatch" {
					payload = `{"model":"Blocked"}`
				}
				original := &trackedModelConstraintBody{reader: strings.NewReader(payload)}
				if mode == "read error" {
					original.reader = &failingModelConstraintReader{}
					payload = `{"model":`
				}
				req := WithRequestModelConstraint(newModelConstraintTestRequest(t, context.Background(), "https://example.invalid/v1/responses", `{"model":"Allowed"}`), "Allowed")
				req.Body = original
				if !replayable {
					req.GetBody = nil
				}
				assertModelConstraintResult(t, ValidateRequestModelConstraint(req), mode != "valid")
				reads := original.reads
				if mode != "read error" {
					assertModelConstraintResult(t, ValidateRequestModelConstraint(req), mode != "valid")
					if original.reads != reads {
						t.Fatal("cached body was read again")
					}
					if replayable {
						clone, err := req.GetBody()
						if err != nil {
							t.Fatal(err)
						}
						if got, err := io.ReadAll(clone); err != nil || string(got) != payload {
							t.Fatalf("replay = %q, error = %v", got, err)
						}
						clone.Close()
					}
				}
				if original.closes != 0 {
					t.Fatal("validation or replay closed the original body")
				}
				if got, err := io.ReadAll(req.Body); err != nil || string(got) != payload {
					t.Fatalf("preserved body = %q, error = %v", got, err)
				}
				if err := req.Body.Close(); err != nil || original.closes != 1 {
					t.Fatalf("close error = %v, original closes = %d", err, original.closes)
				}
			})
		}
	}
}

func TestModelConstraintSendRejectionClosesBody(t *testing.T) {
	for _, mode := range []string{"mismatch", "read error"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			}))
			defer server.Close()
			original := &trackedModelConstraintBody{reader: strings.NewReader(`{"model":"Blocked"}`)}
			if mode == "read error" {
				original.reader = &failingModelConstraintReader{}
			}
			req := WithRequestModelConstraint(newModelConstraintTestRequest(t, context.Background(), server.URL+"/v1/responses", `{"model":"Allowed"}`), "Allowed")
			req.Body = original
			resp, err := SendRequest(req, &config.UpstreamConfig{}, &config.EnvConfig{RequestTimeout: 1000}, false, "Responses")
			if resp != nil {
				resp.Body.Close()
			}
			if !errors.Is(err, ErrRequestModelMismatch) || calls.Load() != 0 || original.closes != 1 {
				t.Fatalf("send error = %v, HTTP requests = %d, original closes = %d", err, calls.Load(), original.closes)
			}
		})
	}
}

func TestModelConstraintLoggingPreservesBodyClose(t *testing.T) {
	const payload = `{"model":"Allowed"}`
	original := &trackedModelConstraintBody{reader: strings.NewReader(payload)}
	req := WithRequestModelConstraint(newModelConstraintTestRequest(t, context.Background(), "https://example.invalid/v1/responses", payload), "Allowed")
	req.Body = original
	assertModelConstraintResult(t, ValidateRequestModelConstraint(req), false)
	cachedBody := req.Body
	logRequestDetails(req, &config.EnvConfig{Env: "development", EnableRequestLogs: true}, "Responses")
	if req.Body != cachedBody {
		t.Error("request logging replaced the verified body cache")
	}
	if got, err := io.ReadAll(req.Body); err != nil || string(got) != payload {
		t.Fatalf("logged body = %q, error = %v", got, err)
	}
	if err := req.Body.Close(); err != nil || original.closes != 1 {
		t.Fatalf("close error = %v, original closes = %d", err, original.closes)
	}
}

func newModelConstraintTestRequest(t *testing.T, ctx context.Context, rawURL, body string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func assertModelConstraintResult(t *testing.T, err error, reject bool) {
	t.Helper()
	if reject && !errors.Is(err, ErrRequestModelMismatch) || !reject && err != nil {
		t.Fatalf("validation error = %v, want mismatch = %v", err, reject)
	}
}
