package common

import (
	"net/http"
	"testing"
)

func TestGlobalContextCapacityFromUpstreamStrictClassification(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		body    string
		matched bool
	}{
		{"real gateway wrapper", 503, gatewayCapacityBody, true},
		{"wrong code", 503, `{"error":{"code":"other","type":"server_error","message":"没有候选物理路由可承载当前上下文：输入估算 1636965 tokens，最大已知窗口 1050000 tokens（已过滤：x）"}}`, false},
		{"wrong type", 503, `{"error":{"code":"service_unavailable","type":"other","message":"没有候选物理路由可承载当前上下文：输入估算 1636965 tokens，最大已知窗口 1050000 tokens（已过滤：x）"}}`, false},
		{"wrong status", 429, gatewayCapacityBody, false},
		{"no numeric evidence", 503, `{"error":{"code":"service_unavailable","type":"server_error","message":"没有候选物理路由可承载当前上下文：输入估算 未知 tokens，最大已知窗口 1050000 tokens（已过滤：x）"}}`, false},
		{"not exceeding", 503, `{"error":{"code":"service_unavailable","type":"server_error","message":"没有候选物理路由可承载当前上下文：输入估算 999 tokens，最大已知窗口 1050000 tokens（已过滤：x）"}}`, false},
		{"zero window", 503, `{"error":{"code":"service_unavailable","type":"server_error","message":"没有候选物理路由可承载当前上下文：输入估算 100 tokens，最大已知窗口 0 tokens（已过滤：x）"}}`, false},
		{"overflow number", 503, `{"error":{"code":"service_unavailable","type":"server_error","message":"没有候选物理路由可承载当前上下文：输入估算 999999999999999999999999999 tokens，最大已知窗口 100 tokens（已过滤：x）"}}`, false},
		{"injected prefix", 503, `{"error":{"code":"service_unavailable","type":"server_error","message":"warn: 没有候选物理路由可承载当前上下文：输入估算 200 tokens，最大已知窗口 100 tokens（已过滤：x）"}}`, false},
		{"ordinary overload", 503, `{"error":{"code":"service_unavailable","type":"server_error","message":"system cpu overloaded"}}`, false},
		{"single endpoint limit", 400, `{"error":{"code":"context_length_exceeded","type":"invalid_request_error","message":"This model's maximum context length is 1050000 tokens. However, you requested 1636965 tokens."}}`, false},
		{"ambiguous explicit code", 400, `{"error":{"code":"context_length_exceeded","type":"invalid_request_error","message":"context limit maybe reached"}}`, false},
		{"explicit global", http.StatusBadRequest, `{"error":{"code":"context_length_exceeded","type":"invalid_request_error","message":"没有候选物理路由可承载当前上下文：输入估算 200 tokens，最大已知窗口 100 tokens（已过滤：x）"}}`, true},
		{"malformed json", 503, `{"error":{"code":"service_unavailable"}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := globalContextCapacityFromUpstream(tc.status, []byte(tc.body))
			if (got != nil) != tc.matched {
				t.Errorf("matched=%v want=%v", got != nil, tc.matched)
			}
		})
	}
}
