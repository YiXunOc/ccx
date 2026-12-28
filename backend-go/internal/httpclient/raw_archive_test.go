package httpclient

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BenedictKing/ccx/internal/rawarchive"
)

func TestRawArchiveDirectFirstHasOneAttemptAndTwoTransports(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "archive")
	store, err := rawarchive.Open(rawarchive.Options{Directory: dir, Protocols: "chat"})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	s := store.Start("correlation", "chat")
	req := newReplayableRequest(t, "exact request bytes")
	req = req.WithContext(rawarchive.WithSession(req.Context(), s))
	makeRT := func(status int) roundTripFunc {
		return func(r *http.Request) (*http.Response, error) {
			b, e := io.ReadAll(r.Body)
			_ = r.Body.Close()
			if e != nil || string(b) != "exact request bytes" {
				t.Errorf("body=%q err=%v", b, e)
			}
			return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("response"))}, nil
		}
	}
	rt := observeTransport(&directFirstRoundTripper{direct: makeRT(403), proxied: makeRT(200)})
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if err = store.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	manifests, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(manifests) != 4 {
		t.Fatalf("manifest count=%d", len(manifests))
	}
	attempts := map[string]bool{}
	trans := map[string]int{}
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
		if m.AttemptID == "" || m.TransportID == "" {
			t.Fatalf("missing ids: %+v", m)
		}
		attempts[m.AttemptID] = true
		trans[m.TransportID]++
		if m.Status == 403 && (m.Terminal != "closed_unread" || m.SavedBytes != 0) {
			t.Fatalf("archive consumed discarded body: %+v", m)
		}
	}
	if len(attempts) != 1 || len(trans) != 2 {
		t.Fatalf("attempts=%v transports=%v", attempts, trans)
	}
	for _, n := range trans {
		if n != 2 {
			t.Fatalf("unpaired transport: %v", trans)
		}
	}
}
