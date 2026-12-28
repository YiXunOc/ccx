package common

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
)

func TestGlobalKeyAffinityRequiresScopedCacheProof(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	body := []byte(`{"model":"sample","input":"test prefix"}`)
	c.Request = httptest.NewRequest("POST", "/v1/responses", strings.NewReader(string(body)))
	c.Request.Header.Set("X-API-Key", "fixture-proxy")
	profile := autopilot.RequestProfile{ChannelKind: "responses", Model: "sample"}
	owner := new(scheduler.ChannelScheduler)
	candidate := scheduler.GlobalKeyCandidate{Route: scheduler.ChannelRouteKey{ChannelUID: "fixture-channel"}, KeyHash: "fixture-hash", Model: "sample", EndpointUID: "fixture-endpoint"}
	rememberGlobalKeyAffinity(c, owner, "session", profile, candidate)
	if affinity, cache := lookupGlobalKeyAffinity(c, owner, "session", profile); affinity == nil || cache != nil {
		t.Fatalf("missing evidence must not yield cache affinity")
	}
	c.Set(globalKeyStateContext, &scheduler.GlobalKeyState{})
	MarkGlobalKeyReportedCacheRead(c)
	if !c.GetBool(globalKeyReportedCacheContext) {
		t.Fatal("explicit upstream cache read not captured")
	}
	digest, ok := globalCacheDigest(body)
	if !ok {
		t.Fatal("fixture digest not computed")
	}
	c.Set(globalKeyReportedCacheContext, globalCacheProof{digest: digest, until: time.Now().Add(time.Minute)})
	rememberGlobalKeyAffinity(c, owner, "session", profile, candidate)
	affinity, cache := lookupGlobalKeyAffinity(c, owner, "session", profile)
	if affinity == nil || cache == nil || affinity.EndpointUID != candidate.EndpointUID || cache.digest != digest {
		t.Fatal("recorded outbound evidence missing")
	}
	state := scheduler.GlobalKeyState{Affinity: affinity}
	if v := state.Score(candidate).PreferenceBonus; v != .06 {
		t.Fatalf("unverified evidence changed session bonus=%g", v)
	}
	c.Set(globalKeyReportedCacheContext, globalCacheProof{digest: digest, until: time.Now().Add(-time.Second)})
	rememberGlobalKeyAffinity(c, owner, "session", profile, candidate)
	if affinity, cache := lookupGlobalKeyAffinity(c, owner, "session", profile); affinity == nil || cache != nil {
		t.Fatal("expired cache evidence must not remove ordinary affinity or grant a bonus")
	}
	c.Request.Header.Set("X-API-Key", "other-fixture-proxy")
	if affinity, cache := lookupGlobalKeyAffinity(c, owner, "session", profile); affinity != nil || cache != nil {
		t.Fatal("different caller inherited affinity")
	}
}
