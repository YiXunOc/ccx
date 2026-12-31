package scheduler

import (
	"sort"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/keypool"
	"github.com/BenedictKing/ccx/internal/metrics"
)

// GlobalKeyCandidate is one executable combination, without credentials.
type GlobalKeyCandidate struct {
	Route                                                             ChannelRouteKey
	KeyIdentity, KeyHash, EndpointUID, URL, Model, Effort, QuotaGroup string
	Price, QualityAdjustment                                          float64
	KeyOrder                                                          int
	VisibleQuality                                                    *GlobalKeyVisibleQuality
}

type globalKeyIdentity struct {
	Route                ChannelRouteKey
	Key, Endpoint, Model string
}

func (c GlobalKeyCandidate) traceWinner(protocol string) *GlobalKeyWinnerIdentity {
	return &GlobalKeyWinnerIdentity{Protocol: protocol, EndpointUID: c.EndpointUID, KeyFingerprint: c.KeyHash}
}

func (c GlobalKeyCandidate) identity() globalKeyIdentity {
	return globalKeyIdentity{c.Route, c.KeyHash, c.EndpointUID, c.Model}
}

type globalKeyGroup struct {
	Route ChannelRouteKey
	Name  string
}

// GlobalKeyState belongs to one serial request, never the shared router.
type GlobalKeyState struct {
	Active          bool
	LastFailedRoute ChannelRouteKey
	Affinity        *GlobalKeyCandidate
	// MatchCacheAffinity checks the previous successful candidate's current payload.
	// The scheduler calls it only for that identity after runtime admission checks.
	MatchCacheAffinity func(GlobalKeyCandidate, *config.UpstreamConfig) bool
	cacheAffinity      *GlobalKeyCandidate
	tried              map[globalKeyIdentity]bool
	groups             map[globalKeyGroup]bool
	priced             map[globalKeyIdentity]bool
	frozen             map[globalKeyIdentity]GlobalKeyCandidate
	low, high          float64
}

func (s *GlobalKeyState) Record(c GlobalKeyCandidate, dispatched bool, group string) {
	if s.tried == nil {
		s.tried = make(map[globalKeyIdentity]bool)
	}
	s.tried[c.identity()] = true
	if dispatched {
		s.LastFailedRoute = c.Route
	}
	if group != "" {
		if s.groups == nil {
			s.groups = make(map[globalKeyGroup]bool)
		}
		s.groups[globalKeyGroup{c.Route, group}] = true
	}
}

func (s *GlobalKeyState) GroupFailed(route ChannelRouteKey, group string) bool {
	return s != nil && group != "" && s.groups[globalKeyGroup{route, group}]
}

// WasPriced keeps the fallback lane from replaying a priced key after live edits.
func (s *GlobalKeyState) WasPriced(route ChannelRouteKey, keyHash string) bool {
	return s != nil && s.priced[globalKeyIdentity{Route: route, Key: keyHash}]
}

func (s *ChannelScheduler) globalKeyRateLimit(u *config.UpstreamConfig, kind ChannelKind, index int, c *GlobalKeyCandidate, now time.Time) (bool, float64, string, bool) {
	if c == nil {
		return false, 0, "", false
	}
	if !keypool.HasEffectiveConfig(u) {
		return false, 0, "", false
	}
	for _, k := range keypool.CandidatesForModel(u, nil, c.Model) {
		if metrics.ModelCircuitKeyHash(k.APIKey) != c.KeyHash {
			continue
		}
		deferred, ratio, cooldown := s.ShouldDeferForRateLimit(kind, index, k.Scope, keypool.ConfigForCandidate(*u, k.Config), now)
		return deferred, ratio, k.Scope, cooldown
	}
	return false, 0, "", false
}

// Do not create or update limiters/load-shed state just to consider a bonus.
// The normal selection and dispatch limiter checks still run afterwards.
func (s *ChannelScheduler) globalCacheRateLimited(u *config.UpstreamConfig, kind ChannelKind, index int, attempt GlobalKeyCandidate, now time.Time) bool {
	lm := s.GetRateLimitManager()
	if lm == nil {
		return false
	}
	apiType := kindAPIType(kind)
	deferred := func(scope string) bool {
		status := lm.GetScoped(apiType, index, scope).PeekStatus(now)
		if status.InCooldown || status.Utilization() >= rateLimitLoadShedHighWatermark {
			return true
		}
		if status.MaxRequests <= 0 && status.MaxConcurrent <= 0 {
			return false
		}
		s.loadShedMu.Lock()
		state := s.loadShedStates[rateLimitLoadShedKey(apiType, index, scope)]
		s.loadShedMu.Unlock()
		return state.shedding && (status.Utilization() >= rateLimitLoadShedLowWatermark || state.lowSince.IsZero() || now.Sub(state.lowSince) < rateLimitLoadShedRecovery)
	}
	if deferred("") {
		return true
	}
	if keypool.HasEffectiveConfig(u) {
		for _, key := range keypool.CandidatesForModel(u, nil, attempt.Model) {
			if metrics.ModelCircuitKeyHash(key.APIKey) == attempt.KeyHash {
				return deferred(key.Scope)
			}
		}
		return true
	}
	return false
}

// GlobalKeyVisibleQuality contains only sanitized numerical evidence. A nil
// value denotes no qualified, replaceable live speed evidence.
type GlobalKeyVisibleQuality struct {
	Delta        float64 `json:"delta"`
	FirstTextMs  int64   `json:"firstTextMs"`
	SampleWeight float64 `json:"sampleWeight"`
	Applied      bool    `json:"applied"`
}

// GlobalKeyScore explains a priced row before final runtime admission.
type GlobalKeyScore struct {
	KeyHash           string                   `json:"keyHash"`
	EndpointUID       string                   `json:"endpointUid"`
	Model             string                   `json:"model"`
	RelativePrice     float64                  `json:"relativePrice"`
	PriceScore        float64                  `json:"priceScore"`
	QualityAdjustment float64                  `json:"qualityAdjustment"`
	PreferenceBonus   float64                  `json:"preferenceBonus"`
	Score             float64                  `json:"score"`
	VisibleQuality    *GlobalKeyVisibleQuality `json:"visibleQuality,omitempty"`
	BaselineScore     float64                  `json:"baselineScore,omitempty"`
	WithVisibleScore  float64                  `json:"withVisibleScore,omitempty"`
}

func (s *GlobalKeyState) Score(c GlobalKeyCandidate) GlobalKeyScore {
	price := 0.0
	if s.high > s.low {
		price = (c.Price - s.low) / (s.high - s.low)
	}
	bonus := 0.0
	if c.Route == s.LastFailedRoute {
		bonus += .02
	}
	if s.Affinity != nil && s.Affinity.identity() == c.identity() {
		bonus += .06
	}
	if s.cacheAffinity != nil && s.cacheAffinity.identity() == c.identity() && s.cacheAffinity.URL == c.URL {
		bonus += .04
	}
	if bonus > .10 {
		bonus = .10
	}
	out := GlobalKeyScore{KeyHash: c.KeyHash, EndpointUID: c.EndpointUID, Model: c.Model, RelativePrice: c.Price, PriceScore: price, QualityAdjustment: c.QualityAdjustment, PreferenceBonus: bonus, Score: price + c.QualityAdjustment - bonus}
	if v := c.VisibleQuality; v != nil {
		out.VisibleQuality = v
		out.BaselineScore = out.Score
		out.WithVisibleScore = price + (c.QualityAdjustment + v.Delta) - bonus
		if v.Applied {
			out.Score = out.WithVisibleScore
			out.QualityAdjustment += v.Delta
		}
	}
	return out
}

func finishGlobalKey(finish func(*config.UpstreamConfig, int, string, ...ChannelInfo) *SelectionResult, ch ChannelInfo, u *config.UpstreamConfig, reason string) *SelectionResult {
	if ch.globalKeyAttempt != nil || ch.globalKeyFallback {
		return finish(u, ch.Index, reason, ch)
	}
	return finish(u, ch.Index, reason)
}

func (s *ChannelScheduler) orderGlobalKeys(channels []ChannelInfo, state *GlobalKeyState, cfg *config.Config, outputFallback map[ChannelRouteKey]bool, ingressModel string, trace *SelectionTrace) []ChannelInfo {
	type row struct {
		ch      ChannelInfo
		attempt GlobalKeyCandidate
		score   float64
		tier    int
	}
	var rows []row
	state.cacheAffinity = nil
	for _, ch := range channels {
		if ch.ManualOrderPreference == "" || len(ch.GlobalKeyCandidates) == 0 {
			continue
		}
		u := s.getUpstreamByRoute(ch.Route)
		if u == nil || u.ChannelUID != ch.Route.ChannelUID {
			continue
		}
		kind := ChannelKind(ch.Route.Kind)
		mm := s.getMetricsManager(kind)
		service := NormalizedMetricsServiceType(kind, u.ServiceType)
		keys := keypool.CandidatesForModel(u, nil, "")
		for _, attempt := range ch.GlobalKeyCandidates {
			id := attempt.identity()
			if state.tried[id] || state.GroupFailed(attempt.Route, attempt.QuotaGroup) {
				continue
			}
			eligible := false
			for _, k := range keys {
				if metrics.ModelCircuitKeyHash(k.APIKey) != attempt.KeyHash {
					continue
				}
				if source := ch.modelSource(ingressModel); u.HasKeyModelMapping(source) {
					target, _ := u.ResolveKeyModel(source, k.APIKey)
					if target != attempt.Model || !protocolPreferenceAllows(cfg, ch.Route, source, target) {
						continue
					}
				}
				if mm != nil && (mm.GetKeyCircuitState(attempt.URL, k.APIKey, service) == metrics.CircuitStateOpen || mm.ModelCircuit().IsModelCircuitOpen(u.ChannelUID, attempt.KeyHash, attempt.Model)) {
					continue
				}
				eligible = true
				break
			}
			if !eligible {
				continue
			}
			liveAttempt := attempt
			if state.Active {
				frozen, ok := state.frozen[id]
				if !ok {
					continue
				}
				attempt = frozen
			}
			if state.MatchCacheAffinity != nil && state.Affinity != nil && id == state.Affinity.identity() &&
				liveAttempt.URL == state.Affinity.URL && attempt.URL == liveAttempt.URL && attempt.Effort == liveAttempt.Effort &&
				!s.globalCacheRateLimited(u, kind, ch.Route.Index, liveAttempt, time.Now()) && state.MatchCacheAffinity(liveAttempt, u) {
				state.cacheAffinity = &liveAttempt
			}
			tier := 0
			if outputFallback[ch.Route.Key()] {
				tier = 1
			}
			rows = append(rows, row{ch: ch, attempt: attempt, tier: tier})
		}
	}
	if !state.Active && len(rows) == 0 {
		return channels
	}
	if !state.Active {
		state.Active = true
		state.frozen = make(map[globalKeyIdentity]GlobalKeyCandidate, len(rows))
		state.low, state.high = cfg.RelativePriceBounds()
		state.priced = make(map[globalKeyIdentity]bool)
		for _, ch := range channels {
			if u := s.getUpstreamByRoute(ch.Route); u != nil && u.ChannelUID == ch.Route.ChannelUID {
				for _, key := range u.APIKeys {
					if u.RelativePriceForKey(key) != nil {
						state.priced[globalKeyIdentity{Route: ch.Route.Key(), Key: metrics.ModelCircuitKeyHash(key)}] = true
					}
				}
			}
		}
		for _, v := range rows {
			state.frozen[v.attempt.identity()] = v.attempt
		}
	}
	less := func(a, b row) bool {
		if a.tier != b.tier {
			return a.tier < b.tier
		}
		if a.score != b.score {
			return a.score < b.score
		}
		if a.attempt.Price != b.attempt.Price {
			return a.attempt.Price < b.attempt.Price
		}
		if a.ch.Priority != b.ch.Priority {
			return a.ch.Priority < b.ch.Priority
		}
		if a.ch.Index != b.ch.Index {
			return a.ch.Index < b.ch.Index
		}
		if a.attempt.KeyOrder != b.attempt.KeyOrder {
			return a.attempt.KeyOrder < b.attempt.KeyOrder
		}
		return false
	}
	qualified := 0
	for i := range rows {
		rows[i].score = state.Score(rows[i].attempt).Score
		if rows[i].attempt.VisibleQuality != nil {
			qualified++
		}
	}
	if trace != nil && qualified > 0 {
		var baseline, proposed, noPreferenceBaseline, noPreferenceProposed row
		applied := false
		for i, r := range rows {
			score := state.Score(r.attempt)
			a, b, c, d := r, r, r, r
			a.score, b.score = score.Score, score.Score
			if v := r.attempt.VisibleQuality; v != nil {
				a.score, b.score = score.BaselineScore, score.WithVisibleScore
				applied = applied || v.Applied
			}
			c.score, d.score = a.score+score.PreferenceBonus, b.score+score.PreferenceBonus
			if i == 0 || less(a, baseline) {
				baseline = a
			}
			if i == 0 || less(b, proposed) {
				proposed = b
			}
			if i == 0 || less(c, noPreferenceBaseline) {
				noPreferenceBaseline = c
			}
			if i == 0 || less(d, noPreferenceProposed) {
				noPreferenceProposed = d
			}
		}
		trace.GlobalKeyLatency = &GlobalKeyLatencyTrace{QualifiedRows: qualified, Applied: applied,
			WinnerChanged:                  baseline.attempt.identity() != proposed.attempt.identity(),
			WithoutPreferenceWinnerChanged: noPreferenceBaseline.attempt.identity() != noPreferenceProposed.attempt.identity(),
			BaselineUID:                    baseline.attempt.Route.ChannelUID, WithVisibleUID: proposed.attempt.Route.ChannelUID,
			BaselineWinner: baseline.attempt.traceWinner(baseline.ch.Route.Kind), WithVisibleWinner: proposed.attempt.traceWinner(proposed.ch.Route.Kind),
			BaselineScore: baseline.score, WithVisibleScore: proposed.score}
	}
	sort.SliceStable(rows, func(i, j int) bool { return less(rows[i], rows[j]) })
	out := make([]ChannelInfo, 0, len(rows)+len(channels))
	for tier := 0; tier < 2; tier++ {
		for _, v := range rows {
			if v.tier != tier {
				continue
			}
			ch, a := v.ch, v.attempt
			ch.globalKeyAttempt = &a
			ch.PinnedKeyIdentity, ch.PinnedEndpointUID, ch.PinnedEffort = a.KeyIdentity, a.EndpointUID, a.Effort
			ch.ActualModel = a.Model
			out = append(out, ch)
		}
		for _, ch := range channels {
			if outputFallback[ch.Route.Key()] != (tier == 1) {
				continue
			}
			u := s.getUpstreamByRoute(ch.Route)
			if u == nil || !u.HasUnpricedAPIKey() {
				continue
			}
			ch.globalKeyFallback = true
			out = append(out, ch)
		}
	}
	return out
}
