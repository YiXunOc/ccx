package handlers

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/gin-gonic/gin"
)

func TestRequestAttemptsAcrossStores(t *testing.T) {
	for _, firstStatus := range []string{metrics.StatusFailed, metrics.StatusRacingLost} {
		t.Run(firstStatus, func(t *testing.T) {
			a, b := metrics.NewChannelLogStore(), metrics.NewChannelLogStore()
			add := func(store *metrics.ChannelLogStore, key, id, status string, seq int) {
				store.Record(key, &metrics.ChannelLog{RequestID: id, RequestCorrelationID: "logical-id", AttemptSeq: seq, Status: status})
			}
			add(a, "a", "local", metrics.StatusFailed, 0)
			add(a, "a", "first", firstStatus, 1)
			add(b, "b", "second", metrics.StatusCompleted, 2)
			router := gin.New()
			route := GetRequestAttempts([]*metrics.ChannelLogStore{a, b})
			router.GET("/api/messages/requests/:correlationId/attempts", route)
			router.GET("/api/responses/requests/:correlationId/attempts", route)
			query := func(kind string, count int, complete, terminal bool) []*metrics.ChannelLog {
				t.Helper()
				w := httptest.NewRecorder()
				router.ServeHTTP(w, httptest.NewRequest("GET", "/api/"+kind+"/requests/logical-id/attempts", nil))
				var got struct {
					AttemptCount       int
					Complete, Terminal bool
					Attempts           []*metrics.ChannelLog
				}
				if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 200 {
					t.Fatalf("query: %d %v", w.Code, err)
				}
				if got.AttemptCount != count || got.Complete != complete || got.Terminal != terminal {
					t.Fatalf("count=%d complete=%v terminal=%v; want %d %v %v", got.AttemptCount, got.Complete, got.Terminal, count, complete, terminal)
				}
				return got.Attempts
			}
			query("messages", 2, false, false)
			a.FinalizeCorrelation("logical-id", 2, 200, 1, 1, metrics.DeliveryCompleted)
			b.FinalizeCorrelation("logical-id", 2, 200, 1, 1, metrics.DeliveryCompleted)
			for _, kind := range []string{"messages", "responses"} {
				got := query(kind, 2, true, true)
				if got[0].RequestID != "first" || got[1].RequestID != "second" {
					t.Fatalf("wrong order: %v", got)
				}
			}
			for i := 0; i < 50; i++ {
				b.Record("b", &metrics.ChannelLog{RequestID: fmt.Sprint(i), Status: metrics.StatusCompleted})
			}
			query("responses", 1, false, true)
		})
	}
}

func TestRequestAttemptsRejectsSequenceGapsAndDuplicates(t *testing.T) {
	store := metrics.NewChannelLogStore()
	for i, seq := range []int{2, 2, 3} {
		store.Record("key", &metrics.ChannelLog{RequestID: fmt.Sprint(i), RequestCorrelationID: "dup", AttemptSeq: seq, Status: metrics.StatusCompleted})
	}
	store.FinalizeCorrelation("dup", 3, 200, 0, 0, metrics.DeliveryCompleted)
	router := gin.New()
	router.GET("/:correlationId", GetRequestAttempts([]*metrics.ChannelLogStore{store}))
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest("GET", "/dup", nil))
	var got struct{ Complete bool }
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Complete {
		t.Fatalf("duplicate/gap chain reported complete: %s", w.Body.String())
	}
}
