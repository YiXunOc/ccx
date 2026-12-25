package common

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
)

func TestSoftTrialResponseBoundary(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		committed, cancelled, definitive bool
	}{
		{name: "retryable before commit"}, {name: "committed stream", committed: true}, {name: "cancelled", cancelled: true}, {name: "definitive request error", definitive: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			parent, cancel := context.WithCancel(httptest.NewRequest(http.MethodPost, "/v1/responses", http.NoBody).Context())
			defer cancel()
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", http.NoBody).WithContext(parent)
			trial := &softTrialAttempt{budget: time.Second}
			selection := &scheduler.SelectionResult{}
			out := runSoftTrial(c, selection, trial, func(b *gin.Context, _ *scheduler.SelectionResult) MultiChannelAttemptResult {
				b.Header("X-Trial-Only", "1")
				if tc.committed {
					if !RacingClaimClientCommitForStream(b, "ok") {
						t.Fatal("commit denied")
					}
					b.String(200, "partial")
					return MultiChannelAttemptResult{LastError: errors.New("stream broke")}
				}
				if tc.cancelled {
					cancel()
					return MultiChannelAttemptResult{LastError: context.Canceled}
				}
				if tc.definitive {
					b.String(400, "invalid")
					return MultiChannelAttemptResult{Handled: true}
				}
				return MultiChannelAttemptResult{FailoverError: &FailoverError{Status: 503}}
			})
			if out.Handled != (tc.committed || tc.cancelled || tc.definitive) {
				t.Fatalf("unexpected outcome: %+v", out)
			}
			if !tc.committed && !tc.definitive && (w.Body.Len() != 0 || w.Header().Get("X-Trial-Only") != "") {
				t.Fatal("trial leaked response")
			}
			if tc.committed && w.Body.String() != "partial" {
				t.Fatal("committed stream lost")
			}
			if tc.definitive && (w.Code != 400 || w.Body.String() != "invalid") {
				t.Fatal("request error lost")
			}
			if c.Request.Context() != parent {
				t.Fatal("original context replaced")
			}
		})
	}
}

func TestSoftTrialBudgetCancelClassifiedAtHTTPBoundary(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer server.Close()
	parent := context.Background()
	ctx, cancel := context.WithTimeout(parent, 20*time.Millisecond)
	defer cancel()
	trial := &softTrialAttempt{parent: parent, reserved: true}
	req, err := http.NewRequestWithContext(context.WithValue(ctx, softTrialContextKey{}, trial), http.MethodPost, server.URL, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	_, err = SendRequestWithLifecycleTrace(req, &config.UpstreamConfig{BaseURL: server.URL}, &config.EnvConfig{}, true, "Responses", nil)
	if !trial.sent || !errors.Is(err, context.DeadlineExceeded) || isClientSideError(err) {
		t.Fatalf("sent=%t err=%v: trial budget lost at HTTP boundary", trial.sent, err)
	}
}

func TestSoftTrialFlushedHeaderReadErrorPreservesParentCancel(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	trial := &softTrialAttempt{parent: parent, sent: true, received: true, firstContentPending: true}
	ctx, cancelTrial := context.WithCancel(context.WithValue(parent, softTrialContextKey{}, trial))
	defer cancelTrial()
	cancelParent()
	for _, err := range []error{ErrUpstreamStreamFailure, ErrStreamReadFailure, context.Canceled} {
		if got := classifySoftTrialCancellation(ctx, err); !isClientSideError(got) {
			t.Fatalf("parent cancellation counted against upstream: %v -> %v", err, got)
		}
	}
}

func TestSoftTrialReadErrorAfterFirstContentIsNotBudgetTimeout(t *testing.T) {
	parent := context.Background()
	trial := &softTrialAttempt{parent: parent, sent: true, received: true}
	ctx, cancel := context.WithCancel(context.WithValue(parent, softTrialContextKey{}, trial))
	cancel()
	if got := classifySoftTrialCancellation(ctx, ErrUpstreamStreamFailure); !errors.Is(got, ErrUpstreamStreamFailure) {
		t.Fatalf("post-content read error must remain distinct: %v", got)
	}
}

func TestSoftTrialBudgetCancelIsNotClientCancel(t *testing.T) {
	parent := context.Background()
	trial := &softTrialAttempt{parent: parent, sent: true}
	ctx, cancel := context.WithCancel(context.WithValue(parent, softTrialContextKey{}, trial))
	cancel()
	got := classifySoftTrialCancellation(ctx, context.Canceled)
	if !errors.Is(got, context.DeadlineExceeded) || isClientSideError(got) {
		t.Fatalf("trial budget must remain upstream timeout, got %v", got)
	}
	parent, stop := context.WithCancel(context.Background())
	trial.parent = parent
	stop()
	if got := classifySoftTrialCancellation(ctx, context.Canceled); !errors.Is(got, context.Canceled) {
		t.Fatalf("parent cancellation must remain neutral, got %v", got)
	}
}

func TestSoftTrialTimeoutLeavesParentUsable(t *testing.T) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", http.NoBody)
	out := runSoftTrial(c, &scheduler.SelectionResult{}, &softTrialAttempt{budget: time.Millisecond}, func(b *gin.Context, _ *scheduler.SelectionResult) MultiChannelAttemptResult {
		<-b.Request.Context().Done()
		if RacingClaimClientCommitForStream(b, "late") {
			t.Fatal("expired trial got commit")
		}
		return MultiChannelAttemptResult{Handled: true, LastError: b.Request.Context().Err()}
	})
	if out.Handled || c.Request.Context().Err() != nil {
		t.Fatalf("fallback unavailable: %+v", out)
	}
}
func TestSoftTrialIngressAndWireGuards(t *testing.T) {
	const base = `{"model":"any","stream":true,"store":false,"max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`
	if !trialBodyAllowed([]byte(base), "chat", false) {
		t.Fatal("safe request rejected")
	}
	for _, extra := range []string{`"tools":[]`, `"store":true`, `"max_tokens":10000`, `"previous_response_id":"x"`, `"background":true`, `"prompt_cache_key":"x"`, `"messages":[{"role":"user","content":"hi"},{"role":"user","content":"more"}]`, `"reasoning_effort":{"invalid":true}`} {
		if trialBodyAllowed([]byte(base[:len(base)-1]+","+extra+"}"), "chat", true) {
			t.Errorf("unsafe wire field: %s", extra)
		}
	}
}
