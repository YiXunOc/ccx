package handlers

import (
	"net/http"
	"sort"

	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/gin-gonic/gin"
)

func metricsStatusTerminal(status string) bool {
	switch status {
	case metrics.StatusCompleted, metrics.StatusFailed, metrics.StatusCancelled, metrics.StatusRacingLost:
		return true
	}
	return false
}

func GetRequestAttempts(channelLogStores []*metrics.ChannelLogStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		correlationID := c.Param("correlationId")
		outbound := make([]*metrics.ChannelLog, 0)
		for _, store := range channelLogStores {
			for _, attempt := range store.GetByCorrelation(correlationID) {
				if attempt.AttemptSeq > 0 {
					outbound = append(outbound, attempt)
				}
			}
		}
		sort.Slice(outbound, func(i, j int) bool {
			if outbound[i].AttemptSeq != outbound[j].AttemptSeq {
				return outbound[i].AttemptSeq < outbound[j].AttemptSeq
			}
			return outbound[i].RequestID < outbound[j].RequestID
		})
		var retries, channelRetries, expected, finalHTTPStatus int
		var finalOutcome metrics.RequestDeliveryOutcome
		allSettled, contiguous, terminal := true, true, false
		attempts := make([]struct {
			*metrics.ChannelLog
			ChannelName string `json:"channelName,omitempty"`
		}, 0, len(outbound))
		for i, attempt := range outbound {
			retries = max(retries, attempt.RetryCount, attempt.RequestRetryCount)
			channelRetries = max(channelRetries, attempt.ChannelRetryCount, attempt.RequestChannelRetryCount)
			contiguous = contiguous && attempt.AttemptSeq == i+1
			allSettled = allSettled && metricsStatusTerminal(attempt.Status)
			if attempt.RequestTerminal {
				terminal = true
				expected = max(expected, attempt.ExpectedAttemptCount)
				finalHTTPStatus = attempt.RequestFinalHTTPStatus
				finalOutcome = attempt.RequestFinalOutcome
			}
			attempts = append(attempts, struct {
				*metrics.ChannelLog
				ChannelName string `json:"channelName,omitempty"`
			}{attempt, attempt.ChannelName})
		}
		c.JSON(http.StatusOK, gin.H{
			"requestCorrelationId": correlationID,
			"attemptCount":         len(attempts),
			"retryCount":           retries,
			"channelRetryCount":    channelRetries,
			"complete":             terminal && expected > 0 && contiguous && allSettled && len(attempts) == expected,
			"terminal":             terminal,
			"inProgress":           !terminal && len(attempts) > 0,
			"expectedAttemptCount": expected,
			"finalStatusCode":      finalHTTPStatus,
			"finalOutcome":         finalOutcome,
			"attempts":             attempts,
		})
	}
}
