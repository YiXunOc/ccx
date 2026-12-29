package responses

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/keypool"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/observability"
)

// sendCompactAttempt qualifies the final outbound model/key, not a candidate.
// The two leases are settled on the actual upstream result, independently of
// any native-to-local fallback that follows this attempt.
func sendCompactAttempt(req *http.Request, upstream *config.UpstreamConfig, apiKey, model string, route compactRoute, env *config.EnvConfig, stream bool, trace *common.RequestLifecycleTrace) (*http.Response, error, *compactError, func(bool)) {
	req = common.WithRequestModelConstraint(req, model)
	if err := common.ValidateRequestModelConstraint(req); err != nil {
		return nil, nil, compactModelMismatch(err), nil
	}
	if !keypool.IsModelAvailableForKey(upstream, apiKey, model) {
		return nil, nil, &compactError{status: http.StatusServiceUnavailable, shouldFailover: true, notSent: true}, nil
	}
	correlationID := observability.Correlation(req.Context())
	if correlationID == "" {
		correlationID = observability.NewCorrelationID()
		req = req.WithContext(observability.WithCorrelation(req.Context(), correlationID))
	}
	manager := route.manager
	keyLease, allowed := manager.AcquireKeyRecoveryLease(upstream.BaseURL, apiKey, route.metricsService, correlationID, model)
	if !allowed {
		return nil, nil, &compactError{status: http.StatusServiceUnavailable, shouldFailover: true, notSent: true}, nil
	}
	tracker := manager.ModelCircuit()
	modelLease, allowed := tracker.AcquireAttempt(upstream.ChannelUID, metrics.ModelCircuitKeyHash(apiKey), model, correlationID)
	if !allowed {
		manager.SettleKeyRecoveryLease(keyLease, false, metrics.FailureClassNone)
		return nil, nil, &compactError{status: http.StatusServiceUnavailable, shouldFailover: true, notSent: true}, nil
	}
	// Another request may isolate the model between the two independent leases.
	if !tracker.ValidateAttempt(modelLease) || !manager.ValidateKeyRecoveryLease(keyLease) {
		tracker.ReleaseAttempt(modelLease)
		manager.SettleKeyRecoveryLease(keyLease, false, metrics.FailureClassNone)
		return nil, nil, &compactError{status: http.StatusServiceUnavailable, shouldFailover: true, notSent: true}, nil
	}
	var once sync.Once
	finish := func(success bool) {
		once.Do(func() {
			if success {
				tracker.RecordAttemptSuccess(modelLease)
				manager.SettleKeyRecoveryLease(keyLease, true, metrics.FailureClassNone)
			} else {
				tracker.ReleaseAttempt(modelLease)
				manager.SettleKeyRecoveryLease(keyLease, false, metrics.FailureClassNone)
			}
		})
	}
	if err := req.Context().Err(); err != nil {
		finish(false)
		return nil, err, &compactError{status: 499, shouldFailover: false, notSent: true, err: err}, nil
	}
	// Recheck immediately before transport; cross-manager admission is not atomic.
	if !tracker.ValidateAttempt(modelLease) || !manager.ValidateKeyRecoveryLease(keyLease) {
		finish(false)
		return nil, nil, &compactError{status: http.StatusServiceUnavailable, shouldFailover: true, notSent: true}, nil
	}
	req, finishLog := common.BeginRequestLogAttempt(req, upstream.ChannelUID, route.apiType, model, apiKey)
	resp, err := common.SendRequestWithLifecycleTrace(req, upstream, env, stream, route.apiType, trace)
	if err != nil {
		finishLog(0, err, nil)
		if errors.Is(err, common.ErrRequestModelMismatch) {
			finish(false)
			return nil, nil, compactModelMismatch(err), nil
		}
		if req.Context().Err() == nil && err != context.Canceled {
			tracker.RecordTransientFailure(modelLease, err.Error())
			manager.SettleKeyRecoveryLease(keyLease, false, metrics.FailureClassTransient)
		}
		finish(false)
		return nil, err, nil, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		finishLog(resp.StatusCode, readErr, body)
		if readErr != nil {
			tracker.RecordTransientFailure(modelLease, readErr.Error())
			manager.SettleKeyRecoveryLease(keyLease, false, metrics.FailureClassTransient)
			finish(false)
			return nil, readErr, nil, nil
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
		class := compactFailureClass(resp.StatusCode, resp.Header.Get("Retry-After"), body)
		if class == metrics.FailureClassTransient {
			tracker.RecordTransientFailure(modelLease, resp.Status)
		}
		manager.SettleKeyRecoveryLease(keyLease, false, class)
		finish(false)
		return resp, nil, nil, nil
	}
	if !stream {
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			finishLog(resp.StatusCode, readErr, nil)
			if req.Context().Err() == nil {
				tracker.RecordTransientFailure(modelLease, readErr.Error())
				manager.SettleKeyRecoveryLease(keyLease, false, metrics.FailureClassTransient)
			}
			finish(false)
			return nil, readErr, nil, nil
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
	}
	var logOnce sync.Once
	return resp, nil, nil, func(success bool) {
		logOnce.Do(func() {
			var outcomeErr error
			if !success {
				outcomeErr = req.Context().Err()
				if outcomeErr == nil {
					outcomeErr = errors.New("compact response processing did not complete")
				}
			}
			finishLog(resp.StatusCode, outcomeErr, nil)
		})
		finish(success)
	}
}

func compactFailureClass(status int, retryAfter string, body []byte) metrics.FailureClass {
	if status == http.StatusTooManyRequests || strings.TrimSpace(retryAfter) != "" {
		return metrics.FailureClassOverloaded
	}
	if status >= 500 {
		if bytes.Contains(bytes.ToLower(body), []byte("model_not_found")) || bytes.Contains(bytes.ToLower(body), []byte("model_not_supported")) {
			return metrics.FailureClassNonRetryable
		}
		return metrics.FailureClassTransient
	}
	return metrics.FailureClassNonRetryable
}

func compactModelMismatch(err error) *compactError {
	return &compactError{status: http.StatusBadRequest, body: []byte(`{"error":"compact 出站模型不匹配"}`), notSent: true, err: err}
}
