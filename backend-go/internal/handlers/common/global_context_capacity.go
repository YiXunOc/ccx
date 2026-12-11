package common

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"

	"github.com/BenedictKing/ccx/internal/scheduler"
)

// A global router rejection is different from one endpoint's context limit.
// Require a structured error and the router's unambiguous phrase and numeric
// evidence; arbitrary prose containing "context" must never stop failover.
var globalCapacityMessage = regexp.MustCompile(`^没有候选物理路由可承载当前上下文：输入估算 ([1-9][0-9]*) tokens，最大已知窗口 ([1-9][0-9]*) tokens（已过滤：.+）$`)
var globalCapacityEnglish = regexp.MustCompile(`^No available channel declares a context window large enough: you requested ([1-9][0-9]*) tokens \(([1-9][0-9]*) in the messages, [0-9]+ in the completion\)\.`)

func globalContextCapacityFromUpstream(status int, body []byte) *scheduler.ContextCapacityError {
	if status != http.StatusServiceUnavailable && status != http.StatusBadRequest && status != http.StatusUnprocessableEntity {
		return nil
	}
	var envelope struct {
		Error struct {
			Code    string `json:"code"`
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &envelope) != nil {
		return nil
	}
	e := envelope.Error
	if e.Code != "context_length_exceeded" && !(status == http.StatusServiceUnavailable && e.Code == "service_unavailable" && e.Type == "server_error") {
		return nil
	}
	var input, window int
	if match := globalCapacityMessage.FindStringSubmatch(e.Message); match != nil {
		var inputErr, windowErr error
		input, inputErr = strconv.Atoi(match[1])
		window, windowErr = strconv.Atoi(match[2])
		if inputErr != nil || windowErr != nil {
			return nil
		}
	} else if e.Code == "context_length_exceeded" {
		// Explicitly coded errors still need global-route evidence; a single
		// endpoint's context_length_exceeded must remain eligible for failover.
		if match := globalCapacityEnglish.FindStringSubmatch(e.Message); match != nil {
			var parseErr error
			input, parseErr = strconv.Atoi(match[2])
			if parseErr != nil {
				return nil
			}
		}
	}
	if input <= 0 || (window > 0 && input <= window) {
		return nil
	}
	if window == 0 && globalCapacityEnglish.FindStringSubmatch(e.Message) == nil {
		return nil
	}
	return &scheduler.ContextCapacityError{InputTokens: input, TotalBudget: input, MaxKnownWindow: window}
}
