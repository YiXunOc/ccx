package common

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/gin-gonic/gin"
)

const globalKeyStateContext = "ccx.global_key_state"
const globalKeyFailedGroupContext = "ccx.global_key_failed_group"
const globalKeyReportedCacheContext = "ccx.global_key_reported_cache"
const maxGlobalCacheBody = 256 << 10

type globalCacheProof struct {
	digest [32]byte
	until  time.Time
}

// MarkGlobalKeyReportedCacheRead accepts only provider-reported cache usage.
// Metrics usage can contain estimates and is not sufficient evidence.
func MarkGlobalKeyReportedCacheRead(c *gin.Context) {
	if _, enabled := c.Get(globalKeyStateContext); enabled {
		c.Set(globalKeyReportedCacheContext, true)
	}
}

func captureGlobalCacheBody(req *http.Request) (digest [32]byte, ok bool) {
	if req == nil || req.GetBody == nil || req.ContentLength <= 0 || req.ContentLength > maxGlobalCacheBody {
		return digest, false
	}
	copyBody, err := req.GetBody()
	if err != nil {
		return digest, false
	}
	defer copyBody.Close()
	data, err := io.ReadAll(io.LimitReader(copyBody, maxGlobalCacheBody+1))
	if err != nil || len(data) == 0 || len(data) > maxGlobalCacheBody {
		return digest, false
	}
	return globalCacheDigest(data)
}

// Providers can remarshal JSON objects in a different property order. Keep
// array order, all fields, and number spellings; only ignore JSON formatting.
func globalCacheDigest(data []byte) (digest [32]byte, ok bool) {
	if len(data) == 0 || len(data) > maxGlobalCacheBody {
		return digest, false
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var body map[string]any
	if err := dec.Decode(&body); err != nil || body == nil {
		return digest, false
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return digest, false
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return digest, false
	}
	return sha256.Sum256(encoded), true
}

type globalKeyAffinityScope struct {
	owner                                *scheduler.ChannelScheduler
	session, kind, model, effort, caller string
	image, tools                         bool
}
type globalKeyAffinityValue struct {
	attempt scheduler.GlobalKeyCandidate
	until   time.Time
	cache   globalCacheProof
}

var globalKeyAffinity = struct {
	sync.Mutex
	items map[globalKeyAffinityScope]globalKeyAffinityValue
}{items: make(map[globalKeyAffinityScope]globalKeyAffinityValue)}

func globalKeySession(c *gin.Context, owner *scheduler.ChannelScheduler, userID string, p autopilot.RequestProfile) (globalKeyAffinityScope, bool) {
	if c == nil || c.Request == nil || userID == "" {
		return globalKeyAffinityScope{}, false
	}
	caller := c.GetHeader("X-API-Key")
	if caller == "" {
		caller = c.GetHeader("Authorization")
	}
	return globalKeyAffinityScope{owner, userID + ":" + p.AgentRole, p.ChannelKind, p.Model, string(p.ClientEffort), autopilot.KeyHashFromAPIKey(caller), p.HasImage, p.ToolUseNeed}, true
}

func lookupGlobalKeyAffinity(c *gin.Context, owner *scheduler.ChannelScheduler, userID string, p autopilot.RequestProfile) (*scheduler.GlobalKeyCandidate, *globalCacheProof) {
	scope, ok := globalKeySession(c, owner, userID, p)
	if !ok {
		return nil, nil
	}
	globalKeyAffinity.Lock()
	defer globalKeyAffinity.Unlock()
	state, ok := globalKeyAffinity.items[scope]
	if !ok {
		return nil, nil
	}
	if !state.until.After(time.Now()) {
		delete(globalKeyAffinity.items, scope)
		return nil, nil
	}
	if state.cache.until.After(time.Now()) {
		return &state.attempt, &state.cache
	}
	return &state.attempt, nil
}

func rememberGlobalKeyAffinity(c *gin.Context, owner *scheduler.ChannelScheduler, userID string, p autopilot.RequestProfile, attempt scheduler.GlobalKeyCandidate) {
	scope, ok := globalKeySession(c, owner, userID, p)
	if !ok {
		return
	}
	now := time.Now()
	globalKeyAffinity.Lock()
	defer globalKeyAffinity.Unlock()
	if len(globalKeyAffinity.items) >= 4096 {
		for k, v := range globalKeyAffinity.items {
			if !v.until.After(now) {
				delete(globalKeyAffinity.items, k)
			}
		}
		if len(globalKeyAffinity.items) >= 4096 {
			for k := range globalKeyAffinity.items {
				delete(globalKeyAffinity.items, k)
				break
			}
		}
	}
	proof, _ := c.Get(globalKeyReportedCacheContext)
	cache, _ := proof.(globalCacheProof)
	globalKeyAffinity.items[scope] = globalKeyAffinityValue{attempt: attempt, until: now.Add(15 * time.Minute), cache: cache}
}
