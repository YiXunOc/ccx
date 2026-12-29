package common

import (
	"net/http"
	"strconv"
	"sync"

	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/routingref"
	"github.com/gin-gonic/gin"
)

const (
	attemptChainStateKey = "ccx.channel_log.attempt_chain"
	attemptBranchKey     = "ccx.channel_log.attempt_branch"
)

type attemptRecord struct {
	requestID, endpoint, key string
	route                    routingref.RouteRef
}

type attemptChainState struct {
	mu                                  sync.Mutex
	seq, retries, channelRetries, round int
	last                                attemptRecord
	stores                              map[*metrics.ChannelLogStore]struct{}
	deliveryOutcome                     metrics.RequestDeliveryOutcome
}

// Each racing branch starts from the same pre-race parent, then follows its own
// predecessors. The request-wide last dispatch is used by the next serial round.
type attemptLogBranch struct {
	group                   string
	parent                  attemptRecord
	retries, channelRetries int
	shadow, dispatched      bool
}

func ensureAttemptChainState(c *gin.Context) *attemptChainState {
	if value, ok := c.Get(attemptChainStateKey); ok {
		return value.(*attemptChainState)
	}
	state := &attemptChainState{stores: make(map[*metrics.ChannelLogStore]struct{})}
	c.Set(attemptChainStateKey, state)
	return state
}

func newAttemptLogRound(c *gin.Context) attemptLogBranch {
	correlationID := EnsureRequestCorrelation(c)
	state := ensureAttemptChainState(c)
	state.mu.Lock()
	defer state.mu.Unlock()
	state.round++
	return attemptLogBranch{
		group:  correlationID + ":" + strconv.Itoa(state.round),
		parent: state.last, retries: state.retries, channelRetries: state.channelRetries,
	}
}

func channelLogDispatch(c *gin.Context, store *metrics.ChannelLogStore, requestID string, route routingref.RouteRef, baseURL, key string) ChannelLogOption {
	state := ensureAttemptChainState(c)
	value, _ := c.Get(attemptBranchKey)
	branch, _ := value.(*attemptLogBranch)
	current := attemptRecord{requestID: requestID, route: route, endpoint: baseURL, key: metrics.ModelCircuitKeyHash(key)}

	state.mu.Lock()
	previous := state.last
	if branch != nil {
		previous = branch.parent
	}
	kind, group := "initial", ""
	parallel := branch != nil && branch.shadow && !branch.dispatched
	if parallel {
		kind = "racing_shadow"
	} else if previous.requestID != "" {
		switch {
		case !current.route.Matches(previous.route):
			kind = "channel_fallback"
			state.channelRetries++
		case current.endpoint != previous.endpoint:
			kind = "endpoint_retry"
		case current.key != previous.key:
			kind = "key_retry"
		default:
			kind = "same_target_retry"
		}
		state.retries++
	}
	state.seq++
	seq, retries, channelRetries := state.seq, state.retries, state.channelRetries
	parent := previous.requestID
	if branch != nil {
		group = branch.group
		if parallel {
			parent = ""
			retries, channelRetries = branch.retries, branch.channelRetries
		}
		branch.parent, branch.dispatched = current, true
	}
	state.last = current
	state.stores[store] = struct{}{}
	state.mu.Unlock()

	return func(log *metrics.ChannelLog) {
		log.AttemptSeq = seq
		log.RetryCount = retries
		log.ChannelRetryCount = channelRetries
		log.AttemptKind = kind
		log.RetryOfRequestID = parent
		log.ParallelGroupID = group
		log.IsRetry = kind != "initial" && kind != "racing_shadow"
	}
}

// SetChannelStreamDeliveryOutcome records a result only for the branch that
// committed the client response. Buffered trials and racing losers are not delivery.
func SetChannelStreamDeliveryOutcome(c *gin.Context, outcome metrics.RequestDeliveryOutcome) {
	if !c.Writer.Written() {
		return
	}
	if gate := gateFromContext(c); gate != nil && (!gate.Claimed() || racingClaimedByOtherBranch(c)) {
		return
	}
	if trial := softTrialFromContext(c.Request.Context()); trial != nil {
		writer := c.Writer
		if observed, ok := writer.(*downstreamWriter); ok {
			writer = observed.ResponseWriter
		}
		if branch, ok := writer.(*racingBranchWriter); !ok || !branch.isCommitted() {
			return
		}
	}
	value, ok := c.Get(attemptChainStateKey)
	if !ok {
		return
	}
	state := value.(*attemptChainState)
	state.mu.Lock()
	state.deliveryOutcome = outcome
	state.mu.Unlock()
}

// FinishChannelLogRequest runs once at the logical request boundary, after all
// routing branches have settled. Retain the terminal evidence with the ring
// entries, so it has the same lifetime as the visible timeline.
func FinishChannelLogRequest(c *gin.Context) {
	value, ok := c.Get(attemptChainStateKey)
	if !ok {
		return
	}
	state := value.(*attemptChainState)
	state.mu.Lock()
	defer state.mu.Unlock()
	correlationID := c.GetString("ccx.request_correlation_id")
	status := 0
	if c.Writer.Written() {
		status = c.Writer.Status()
	}
	outcome := state.deliveryOutcome
	switch {
	case outcome != "": // An explicit protocol outcome takes precedence over HTTP status.
	case c.Request.Context().Err() != nil:
		outcome = metrics.DeliveryCancelled
	case status >= http.StatusBadRequest:
		outcome = metrics.DeliveryFailed
	case status >= http.StatusOK && status < http.StatusMultipleChoices:
		outcome = metrics.DeliveryCompleted
	default:
		outcome = metrics.DeliveryUnknown
	}
	for store := range state.stores {
		store.FinalizeCorrelation(correlationID, state.seq, status, state.retries, state.channelRetries, outcome)
	}
}

// NewDispatchedChannelLog lets handlers that don't use TryUpstreamWithAllKeys
// create a live channel log at the same transport boundary and complete it in
// their existing response path. A local rejection never creates an attempt.
func NewDispatchedChannelLog(c *gin.Context, store *metrics.ChannelLogStore, route routingref.RouteRef,
	metricsKey, channelName, model, originalModel, apiKey, baseURL, interfaceType, operation, requestKind string,
) (*RequestLifecycleTrace, func(int, bool, string)) {
	correlationID := EnsureRequestCorrelation(c)
	var requestID string
	trace := &RequestLifecycleTrace{
		OnDispatch: func() {
			requestID = CreatePendingLog(store, metricsKey, route.Index, channelName, model, originalModel, "", "",
				apiKey, baseURL, interfaceType, operation, metrics.RequestSourceProxy, AgentContextFromGin(c), SessionIDFromGin(c),
				WithRequestCorrelationID(correlationID), WithChannelUID(route.ChannelUID), WithRequestKind(requestKind),
				WithRacingRole(c.GetString("ccx.racing.role")), func(log *metrics.ChannelLog) {
					channelLogDispatch(c, store, log.RequestID, route, baseURL, apiKey)(log)
				})
		},
	}
	return trace, func(status int, success bool, errInfo string) {
		if status == 499 && c.Request.Context().Err() != nil {
			errInfo = "client canceled"
		}
		CompleteChannelLogWithRacingOutcome(store, metricsKey, requestID, c)
		CompleteLog(store, metricsKey, requestID, status, success && status >= http.StatusOK && status < http.StatusMultipleChoices, errInfo, false)
	}
}
