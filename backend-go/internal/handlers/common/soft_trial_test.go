package common

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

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
