package responses

import "testing"

func TestHasResponsesReasoningEvidence(t *testing.T) {
	cases := []struct {
		name, event string
		want        bool
	}{
		{"reasoning delta", "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"think\"}\n\n", true},
		{"reasoning item", "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"reasoning\"}}\n\n", true},
		{"plain output is not evidence", "data: {\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}\n\n", false},
		{"empty reasoning delta is not evidence", "data: {\"type\":\"response.reasoning_text.delta\",\"delta\":\" \"}\n\n", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasResponsesReasoningEvidence(tc.event); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestResponsesReasoningUnsupportedErrorClassification(t *testing.T) {
	cases := []struct {
		name, body string
		want       bool
	}{
		{"explicit unsupported parameter", `{"error":{"code":"unsupported_parameter","param":"reasoning"}}`, true},
		{"ordinary model failure", `{"error":{"code":"server_error","message":"reasoning failed"}}`, false},
		{"ordinary invalid request", `{"error":{"code":"invalid_request_error","param":"temperature"}}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isExplicitReasoningUnsupportedError(tc.body); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}
