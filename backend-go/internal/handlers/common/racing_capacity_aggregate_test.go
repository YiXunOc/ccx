package common_test

import (
	"net/http"

	"strings"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/racing"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
)

// A racing shadow's actual upstream failure outranks the primary's capacity
// failure when neither branch delivered a response.
func TestRacingCapacityPrimaryShadowRealFailurePreserved(t *testing.T) {
	env := racingTestEnv(t, nil)
	installRacingHub(t, racingCandidateList("ch_second"), racing.Behavior{MaxShadows: 1, StreamFloorMs: 20})
	c := newRacingGinContext()
	selection := racingPrimarySelection(t, env)
	_, result := common.RunRacingAttempt(c, func(c *gin.Context, sel *scheduler.SelectionResult) common.MultiChannelAttemptResult {
		if sel.Route.ChannelUID == "ch_first" {
			time.Sleep(80 * time.Millisecond)
			return common.MultiChannelAttemptResult{Route: sel.Route, Attempted: true, LastError: &scheduler.ContextCapacityError{InputTokens: 200, TotalBudget: 200, MaxKnownWindow: 100}}
		}
		return common.MultiChannelAttemptResult{Route: sel.Route, Attempted: true, FailoverError: &common.FailoverError{Status: 502, Body: []byte(`{"error":{"message":"actual outage"}}`)}}
	}, racingInput(env, selection))
	if result.FailoverError == nil || result.FailoverError.Status != http.StatusBadGateway || !strings.Contains(string(result.FailoverError.Body), "actual outage") {
		t.Errorf("shadow upstream fault lost: %+v", result)
	}
	if c.Writer.Written() {
		t.Error("failed candidates must not commit writer")
	}

}
