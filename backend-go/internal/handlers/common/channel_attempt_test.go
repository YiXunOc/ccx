package common

import (
	"net/http/httptest"
	"testing"

	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/routingref"
	"github.com/gin-gonic/gin"
)

func TestAttemptChainUsesPhysicalTargetsAndBranchLocalParents(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/", nil)
	store := metrics.NewChannelLogStore()
	routeA := routingref.RouteRef{Kind: "messages", ChannelUID: "A"}
	routeB := routingref.RouteRef{Kind: "responses", ChannelUID: "B"}
	routeC := routingref.RouteRef{Kind: "chat", ChannelUID: "C"}
	dispatch := func(c *gin.Context, id string, r routingref.RouteRef, url, key string, seq, retries, channels int, kind, parent, pg string) {
		t.Helper()
		log := &metrics.ChannelLog{}
		channelLogDispatch(c, store, id, r, url, key)(log)
		if log.AttemptSeq != seq || log.RetryCount != retries || log.ChannelRetryCount != channels || log.AttemptKind != kind || log.RetryOfRequestID != parent || log.ParallelGroupID != pg {
			t.Fatalf("%s incorrect metadata: %+v", id, log)
		}
	}
	round := newAttemptLogRound(c)
	primary := round
	c.Set(attemptBranchKey, &primary)
	sc := c.Copy()
	shadow := round
	shadow.shadow = true
	sc.Set(attemptBranchKey, &shadow)
	dispatch(sc, "shadow", routeB, "b", "1", 1, 0, 0, "racing_shadow", "", round.group)
	dispatch(c, "primary", routeA, "a", "1", 2, 0, 0, "initial", "", round.group)
	c.Set(attemptBranchKey, nil)
	dispatch(c, "fallback", routeC, "c", "1", 3, 1, 1, "channel_fallback", "primary", "")
	dispatch(c, "key", routeC, "c", "2", 4, 2, 1, "key_retry", "fallback", "")
	dispatch(c, "endpoint", routeC, "d", "2", 5, 3, 1, "endpoint_retry", "key", "")
	dispatch(c, "same", routeC, "d", "2", 6, 4, 1, "same_target_retry", "endpoint", "")
}

func TestChannelAttemptEvictionKeepsDispatchedIdentity(t *testing.T) {
	for _, phase := range []string{"before dispatch", "after dispatch", "remove bucket", "clear store", "not dispatched"} {
		t.Run(phase, func(t *testing.T) {
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx.Request = httptest.NewRequest("POST", "/", nil)
			store := metrics.NewChannelLogStore()
			cid := EnsureRequestCorrelation(ctx)
			first := CreatePendingLog(store, "prior", 0, "first", "m", "", "", "", "fixture-a", "https://example.com", "Messages", "", metrics.RequestSourceProxy, nil, "", WithRequestCorrelationID(cid))
			r1 := routingref.RouteRef{Kind: "messages", ChannelUID: "first"}
			store.Update("prior", first, channelLogDispatch(ctx, store, first, r1, "https://example.com", "fixture-a"))
			CompleteLog(store, "prior", first, 502, false, "upstream failed", false)
			id := CreatePendingLog(store, "bucket", 1, "second", "m", "", "", "", "fixture-b", "https://example.com", "Messages", "", metrics.RequestSourceProxy, nil, "", WithRequestCorrelationID(cid), WithChannelUID("second"))
			r2 := routingref.RouteRef{Kind: "messages", Index: 1, ChannelUID: "second"}
			dispatch := func() {
				store.Update("bucket", id, channelLogDispatch(ctx, store, id, r2, "https://example.com", "fixture-b"))
			}
			if phase == "after dispatch" {
				dispatch()
			}
			for i := 0; i < 50; i++ {
				store.Record("bucket", &metrics.ChannelLog{RequestID: GenerateRequestID(), ChannelUID: "other", Status: metrics.StatusCompleted})
			}
			if phase != "after dispatch" && phase != "not dispatched" {
				dispatch()
			}
			switch phase {
			case "remove bucket":
				store.Remove([]string{"bucket"})
				store.Record("bucket", &metrics.ChannelLog{RequestID: "new", Status: metrics.StatusCompleted})
			case "clear store":
				store.ClearAll()
				store.Record("bucket", &metrics.ChannelLog{RequestID: "new", Status: metrics.StatusCompleted})
			}
			CompleteLog(store, "bucket", id, 200, phase != "not dispatched", "", false)
			if phase == "remove bucket" || phase == "clear store" {
				if rows := store.Get("bucket"); len(rows) != 1 || rows[0].RequestID != "new" {
					t.Fatal("deleted attempt was resurrected")
				}
				return
			}
			w := ctx.Writer
			w.WriteHeaderNow()
			FinishChannelLogRequest(ctx)
			rows := store.GetByCorrelation(cid)
			if phase == "not dispatched" {
				for _, row := range rows {
					if row.RequestID == id && row.AttemptSeq != 0 {
						t.Fatal("local candidate counted as dispatched")
					}
				}
				return
			}
			if len(rows) != 2 {
				t.Fatalf("correlation returned %d attempts, want 2", len(rows))
			}
			row := rows[1]
			if row.RequestID != id || row.ChannelUID != "second" || row.AttemptSeq != 2 || row.AttemptKind != "channel_fallback" || row.RetryOfRequestID != first || row.RetryCount != 1 || row.ChannelRetryCount != 1 || !row.IsRetry || !row.Success || !row.RequestTerminal || row.ExpectedAttemptCount != 2 {
				t.Fatalf("recovered channel attempt lost metadata: %+v", row)
			}
			CompleteLog(store, "bucket", id, 500, false, "late completion", false)
			if rows := store.GetByCorrelation(cid); len(rows) != 2 || !rows[1].Success {
				t.Fatal("late completion replaced the terminal row")
			}
		})
	}
}
