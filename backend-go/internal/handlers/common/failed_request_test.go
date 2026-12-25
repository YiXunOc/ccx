package common

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/logger"
	"github.com/BenedictKing/ccx/internal/middleware"
	"github.com/gin-gonic/gin"
)

func TestFailedRequestSnapshotAndPrivacy(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const body = `{"model":"original-model","input":[{"role":"user","content":"captured fixture"}],"credentials":{"token":"never-log-this"},"inline":"Bearer other-fixture-secret"}`
	env := &config.EnvConfig{ProxyAccessKey: "fixture-authorization-key"}
	for _, tc := range []struct {
		name                string
		status, limit       int
		auth, cancel, panic bool
		capture             string
	}{
		{"gzip original", 502, 1024, true, false, false, "captured"},
		{"over capture limit", 502, 8, true, false, false, "over_limit"},
		{"panic recovered", 500, 1024, true, false, true, "captured"},
		{"unauthorized", 401, 1024, false, false, false, ""},
		{"cancelled", 502, 1024, true, true, false, "captured"},
		{"success", 200, 1024, true, false, false, "captured"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			sink, err := logger.NewRequestLog(dir)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = sink.Close(context.Background()) })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			router := gin.New()
			router.Use(gin.RecoveryWithWriter(io.Discard))
			router.POST("/proxy", WithRequestLog(func() *logger.FailedRequestLog { return sink }, tc.limit, "responses", func(c *gin.Context) {
				middleware.ProxyAuthMiddleware(env)(c)
				if c.IsAborted() {
					return
				}
				read, err := ReadRequestBody(c, 1024)
				if err != nil || string(read) != body {
					t.Errorf("read body changed: %v", err)
					return
				}
				replay, err := io.ReadAll(c.Request.Body)
				if err != nil || string(replay) != body {
					t.Errorf("business replay changed: %v", err)
				}
				c.Set("requestBodyBytes", []byte(`{"model":"mapped-model"}`))
				if tc.panic {
					panic(errors.New("fixture panic"))
				}
				if tc.cancel {
					cancel()
				}
				c.Status(tc.status)
			}))
			var payload bytes.Buffer
			zw := gzip.NewWriter(&payload)
			_, _ = zw.Write([]byte(body))
			if err = zw.Close(); err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, "/proxy?key=query-secret-fixture", &payload).WithContext(ctx)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Encoding", "gzip")
			if tc.auth {
				req.Header.Set("X-Api-Key", "fixture-authorization-key")
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			if w.Code != tc.status {
				t.Fatalf("status=%d want %d", w.Code, tc.status)
			}
			if err = sink.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(dir, "request-logs.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			if tc.capture == "" {
				if len(data) > 0 {
					t.Fatal("unexpected diagnostic")
				}
				return
			}
			var row failedRecord
			if err = json.Unmarshal(data, &row); err != nil {
				t.Fatal(err)
			}
			if row.Request.CaptureStatus != tc.capture || row.Request.BodyBytes != len(body) || row.Final.Status != tc.status || row.Request.ContentEncoding != "gzip" {
				t.Fatalf("capture metadata mismatch: %s bytes=%d status=%d", row.Request.CaptureStatus, row.Request.BodyBytes, row.Final.Status)
			}
			if tc.capture == "captured" && (!strings.Contains(string(row.Request.Body), "captured fixture") || row.Request.Model != "original-model") {
				t.Fatal("original conversation missing")
			}
			if tc.cancel && row.Outcome != "cancelled" {
				t.Fatal("cancellation not recorded")
			}
			if tc.panic && (row.Final.Kind != "panic" || !strings.Contains(row.Final.Stack, "TestFailedRequestSnapshotAndPrivacy")) {
				t.Fatal("panic evidence missing")
			}
			for _, s := range []string{"never-log-this", "other-fixture-secret", "fixture-authorization-key", "query-secret-fixture", "mapped-model"} {
				if bytes.Contains(data, []byte(s)) {
					t.Fatal("sensitive or rewritten value was logged")
				}
			}
		})
	}
}
