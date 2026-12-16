package messagescompat

import (
	"encoding/json"
	"testing"
)

func TestNormalizeThinking(t *testing.T) {
	cases := []struct {
		name, mode, input, effort, wantThinking, wantEffort, wantError string
		decided, changed                                               bool
	}{
		{name: "opus 5.5 legacy budget", mode: "adaptive_always_on", input: `{"model":"claude-opus-5-5","thinking":{"type":"enabled","budget_tokens":8192},"messages":[]}`, wantThinking: "adaptive", changed: true},
		{name: "opus 5.5 no parameters", mode: "adaptive_always_on", input: `{"model":"claude-opus-5-5","messages":[]}`},
		{name: "opus 5.5 decided effort", mode: "adaptive_always_on", input: `{"model":"claude-opus-5-5","thinking":{"type":"enabled","budget_tokens":8192},"messages":[]}`, effort: "high", decided: true, wantThinking: "adaptive", wantEffort: "high", changed: true},
		{name: "opus 5.5 explicit effort", mode: "adaptive_always_on", input: `{"model":"claude-opus-5-5","thinking":{"type":"adaptive"},"output_config":{"effort":"medium"},"messages":[]}`, wantThinking: "adaptive", wantEffort: "medium"},
		{name: "opus 5.5 off is not low", mode: "adaptive_always_on", input: `{"model":"claude-opus-5-5","thinking":{"type":"disabled"},"messages":[]}`, wantError: "thinking_not_disableable"},
		{name: "opus 5.5 automatic off is not low", mode: "adaptive_always_on", input: `{"model":"claude-opus-5-5","messages":[]}`, effort: "off", decided: true, wantError: "thinking_not_disableable"},
		{name: "old extended unchanged", mode: "extended", input: `{"model":"claude-opus-4-5","thinking":{"type":"enabled","budget_tokens":8192},"messages":[]}`, wantThinking: "enabled"},
		{name: "old adaptive rejected", mode: "extended", input: `{"model":"claude-opus-4-5","thinking":{"type":"adaptive"},"messages":[]}`, wantError: "thinking_mode_unsupported"},
		{name: "dual mode legacy unchanged", mode: "adaptive", input: `{"model":"claude-opus-4-6","thinking":{"type":"enabled","budget_tokens":8192},"messages":[]}`, wantThinking: "enabled"},
		{name: "unknown preserved", input: `{"model":"thirdparty","thinking":{"type":"enabled","budget_tokens":8192},"messages":[]}`, wantThinking: "enabled"},
		{name: "sonnet disabled converts between tools", mode: "adaptive_always_on", input: `{"model":"claude-sonnet-5-5","thinking":{"type":"disabled"},"output_config":{"effort":"high"},"messages":[]}`, wantThinking: "between_tools", wantEffort: "high", changed: true},
		{name: "sonnet decided off converts between tools", mode: "adaptive_always_on", input: `{"model":"claude-sonnet-5-5","messages":[]}`, effort: "off", decided: true, wantThinking: "between_tools", wantEffort: "high", changed: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result, err := NormalizeThinking([]byte(tc.input), Capability{Mode: tc.mode, Model: extractModel(tc.input), Provider: "anthropic"}, Decision{Effort: tc.effort, Decided: tc.decided})
			if tc.wantError != "" {
				if err == nil || err.Code != tc.wantError {
					t.Fatalf("error=%v, want %s", err, tc.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if result.Changed != tc.changed {
				t.Fatalf("changed=%v, want %v", result.Changed, tc.changed)
			}
			var got map[string]any
			if err := json.Unmarshal(result.Body, &got); err != nil {
				t.Fatal(err)
			}
			thinking, _ := got["thinking"].(map[string]any)
			typ, _ := thinking["type"].(string)
			if typ != tc.wantThinking {
				t.Fatalf("thinking=%v want %s", thinking, tc.wantThinking)
			}
			if _, ok := thinking["budget_tokens"]; ok && tc.changed {
				t.Fatalf("old budget remains: %v", thinking)
			}
			output, _ := got["output_config"].(map[string]any)
			gotEffort, _ := output["effort"].(string)
			if gotEffort != tc.wantEffort {
				t.Fatalf("effort=%s want %s", gotEffort, tc.wantEffort)
			}
		})
	}
}
func extractModel(s string) string {
	var m struct {
		Model string `json:"model"`
	}
	_ = json.Unmarshal([]byte(s), &m)
	return m.Model
}
