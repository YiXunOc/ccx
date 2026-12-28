package common

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/middleware"
	"github.com/BenedictKing/ccx/internal/rawarchive"
	"github.com/gin-gonic/gin"
)

func TestRawArchiveQuotaLossDuringSSEDoesNotChangeBusiness(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "archive")
	store, err := rawarchive.Open(rawarchive.Options{Directory: dir, Protocols: "chat", MaxBytes: 9000})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	first := "data: first\r\n\r\n"
	middle := "data: " + strings.Repeat("x", 10000) + "\n\n"
	last := "data: [DONE]\r\n\r\n"
	call := func(store *rawarchive.Store, key string) *httptest.ResponseRecorder {
		r := gin.New()
		r.POST("/chat", WithRawArchive(store, "chat", func(c *gin.Context) {
			middleware.ProxyAuthMiddleware(&config.EnvConfig{ProxyAccessKey: "fixture"})(c)
			if c.IsAborted() {
				return
			}
			c.Header("Content-Type", "text/event-stream")
			for _, part := range []string{first, middle, last} {
				_, e := io.WriteString(c.Writer, part)
				if e != nil {
					t.Errorf("business write: %v", e)
				}
				c.Writer.Flush()
			}
		}))
		req := httptest.NewRequest("POST", "/chat", nil)
		req.Header.Set("X-Api-Key", key)
		out := httptest.NewRecorder()
		r.ServeHTTP(out, req)
		return out
	}
	if got := call(store, "invalid"); got.Code != 401 {
		t.Fatalf("invalid key status=%d", got.Code)
	}
	baseline, active := call(nil, "fixture"), call(store, "fixture")
	if active.Code != baseline.Code || !active.Flushed || !bytes.Equal(active.Body.Bytes(), baseline.Body.Bytes()) {
		t.Fatal("archive changed business response")
	}
	if err = store.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.Stats().QuotaDropped == 0 {
		t.Fatal("quota loss was not observable")
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) != 2 {
		t.Fatalf("record count=%d (unauthenticated request must not be captured)", len(files))
	}
	for _, f := range files {
		data, e := os.ReadFile(f)
		if e != nil {
			t.Fatal(e)
		}
		var m rawarchive.Manifest
		if e = json.Unmarshal(data, &m); e != nil {
			t.Fatal(e)
		}
		if m.Boundary != rawarchive.ClientResponse {
			continue
		}
		if m.Complete || m.Loss != "quota" || m.ObservedBytes != int64(active.Body.Len()) {
			t.Fatalf("wrong archive outcome: %+v", m)
		}
		p, e := os.ReadFile(filepath.Join(dir, m.Body))
		if e != nil || string(p) != first {
			t.Fatalf("saved prefix=%q err=%v", p, e)
		}
	}
}

func TestRawArchiveDiskLossMidStreamDoesNotChangeBusiness(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "archive")
	store, e := rawarchive.Open(rawarchive.Options{Directory: dir, Protocols: "chat"})
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close(context.Background())
	const first = "data: first\n\n"
	const rest = "data: second\n\ndata: [DONE]\n\n"
	handler := func(c *gin.Context) {
		middleware.ProxyAuthMiddleware(&config.EnvConfig{ProxyAccessKey: "fixture"})(c)
		_, _ = c.Writer.WriteString(first)
		c.Writer.Flush()
		if c.GetHeader("X-Test-Inject") != "" {
			// Replace the output file with a directory after the first chunk is on
			// disk. This forces a real open/write failure even when tests run as root.
			deadline := time.Now().Add(3 * time.Second)
			for {
				names, _ := filepath.Glob(filepath.Join(dir, "*.part"))
				if len(names) == 1 {
					if b, e := os.ReadFile(names[0]); e == nil && string(b) == first {
						if e = os.Rename(names[0], names[0]+".saved"); e != nil {
							t.Fatal(e)
						}
						if e = os.Mkdir(names[0], 0700); e != nil {
							t.Fatal(e)
						}
						break
					}
				}
				if time.Now().After(deadline) {
					t.Fatal("first chunk not archived before fault injection")
				}
				time.Sleep(time.Millisecond)
			}
		}
		_, _ = c.Writer.WriteString(rest)
		c.Writer.Flush()
	}
	run := func(s *rawarchive.Store, inject bool) *httptest.ResponseRecorder {
		r := gin.New()
		r.POST("/chat", WithRawArchive(s, "chat", handler))
		req := httptest.NewRequest("POST", "/chat", nil)
		req.Header.Set("X-Api-Key", "fixture")
		if inject {
			req.Header.Set("X-Test-Inject", "yes")
		}
		out := httptest.NewRecorder()
		r.ServeHTTP(out, req)
		return out
	}
	baseline, observed := run(nil, false), run(store, true)
	if baseline.Code != observed.Code || !observed.Flushed || !bytes.Equal(baseline.Body.Bytes(), observed.Body.Bytes()) {
		t.Fatal("disk failure changed business output")
	}
	if e = store.Close(context.Background()); e != nil {
		t.Fatal(e)
	}
	if store.Stats().WriteFailed == 0 {
		t.Fatal("disk fault was not observed")
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	var response bool
	for _, f := range files {
		data, e := os.ReadFile(f)
		if e != nil {
			t.Fatal(e)
		}
		var m rawarchive.Manifest
		if e = json.Unmarshal(data, &m); e != nil {
			t.Fatal(e)
		}
		if m.Boundary != rawarchive.ClientResponse {
			continue
		}
		response = true
		if m.Complete || m.Loss != "io" || m.SavedBytes != int64(len(first)) {
			t.Fatalf("manifest: %+v", m)
		}
	}
	if !response {
		t.Fatal("response manifest missing")
	}
}

func TestRawArchiveRacingRecordsOnlyCommittedBytes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "archive")
	store, err := rawarchive.Open(rawarchive.Options{Directory: dir, Protocols: "chat"})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	r := gin.New()
	r.POST("/chat", WithRawArchive(store, "chat", func(c *gin.Context) {
		middleware.ProxyAuthMiddleware(&config.EnvConfig{ProxyAccessKey: "fixture"})(c)
		loser := newRacingBranchWriter(c.Writer)
		winner := newRacingBranchWriter(c.Writer)
		_, _ = loser.WriteString("discarded")
		loser.Discard()
		_, _ = winner.WriteString("buffered\r\n")
		winner.Commit()
		_, _ = winner.WriteString("live\n")
		winner.Flush()
	}))
	req := httptest.NewRequest(http.MethodPost, "/chat", nil)
	req.Header.Set("X-Api-Key", "fixture")
	out := httptest.NewRecorder()
	r.ServeHTTP(out, req)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err = store.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if out.Body.String() != "buffered\r\nlive\n" || !out.Flushed {
		t.Fatalf("business output=%q", out.Body)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.part"))
	if len(files) != 1 {
		t.Fatalf("files=%v", files)
	}
	b, e := os.ReadFile(files[0])
	if e != nil || !bytes.Equal(b, out.Body.Bytes()) {
		t.Fatalf("archive output=%q (%v)", b, e)
	}
}
