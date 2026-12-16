// Package messagescompat owns model-specific thinking adaptation for Messages wire requests.
package messagescompat

import (
	"encoding/json"
	"strings"
)

type Capability struct {
	Model    string
	Provider string
	Endpoint string
	Mode     string
	Efforts  []string
}
type Decision struct {
	Effort  string
	Decided bool
}
type Result struct {
	Body    []byte
	Changed bool
	Reason  string
}
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string           { return e.Message }
func reject(code, message string) *Error { return &Error{Code: code, Message: message} }

// NormalizeThinking changes only top-level Messages thinking controls. Unknown providers
// and models remain untouched. A budget is not numerically convertible to effort.
func NormalizeThinking(body []byte, cap Capability, decision Decision) (Result, *Error) {
	unchanged := Result{Body: body}
	if cap.Provider != "anthropic" || cap.Mode == "" {
		return unchanged, nil
	}
	var req map[string]any
	if err := json.Unmarshal(body, &req); err != nil {
		return unchanged, reject("invalid_messages_body", "invalid Messages JSON")
	}
	thinking, _ := req["thinking"].(map[string]any)
	typ, _ := thinking["type"].(string)
	output, _ := req["output_config"].(map[string]any)
	explicitEffort, _ := output["effort"].(string)
	effort := explicitEffort
	if decision.Decided {
		effort = decision.Effort
	}
	if effort != "" && effort != "off" && effort != "none" && effort != "disabled" && len(cap.Efforts) > 0 && !contains(cap.Efforts, effort) {
		return unchanged, reject("thinking_effort_unsupported", "effort is not supported by the selected Messages model")
	}
	switch cap.Mode {
	case "extended":
		if typ == "adaptive" {
			return unchanged, reject("thinking_mode_unsupported", "selected Messages model does not support adaptive thinking")
		}
		return unchanged, nil
	case "adaptive", "adaptive_only", "adaptive_always_on":
	default:
		return unchanged, nil
	}
	if cap.Model == "claude-sonnet-5-5" && (typ == "disabled" || effort == "off" || effort == "none" || effort == "disabled") {
		if effort == "xhigh" || effort == "max" {
			return unchanged, reject("thinking_mode_unsupported", "between_tools is unavailable at this effort")
		}
		if thinking == nil {
			thinking = map[string]any{}
		}
		thinking["type"] = "between_tools"
		delete(thinking, "budget_tokens")
		req["thinking"] = thinking
		if decision.Decided {
			if output == nil {
				output = map[string]any{}
			}
			if effort == "off" || effort == "none" || effort == "disabled" {
				// No explicit effort means the model default; high is the safe upper bound for between_tools.
				if explicitEffort == "" {
					output["effort"] = "high"
				}
			}
			req["output_config"] = output
		}
		encoded, err := json.Marshal(req)
		if err != nil {
			return unchanged, reject("invalid_messages_body", "failed to encode Messages request")
		}
		return Result{Body: encoded, Changed: true, Reason: "disable_to_between_tools"}, nil
	}
	if typ == "disabled" || effort == "off" || effort == "none" || effort == "disabled" {
		if cap.Mode == "adaptive_always_on" {
			// Sonnet 5.5 permits between_tools but never disabled.
			if typ != "between_tools" {
				return unchanged, reject("thinking_not_disableable", "selected Messages model does not support disabling thinking")
			}
		} else if decision.Decided && (effort == "off" || effort == "none" || effort == "disabled") && typ != "disabled" {
			return unchanged, reject("thinking_mode_unsupported", "automatic off cannot be represented without changing the selected thinking mode")
		}
	}
	if typ == "between_tools" {
		if cap.Model != "claude-sonnet-5-5" || effort == "xhigh" || effort == "max" {
			return unchanged, reject("thinking_mode_unsupported", "between_tools is unavailable for this model or effort")
		}
		if !decision.Decided {
			return unchanged, nil
		}
	}
	if typ == "disabled" && (cap.Model == "claude-opus-5" || cap.Model == "claude-haiku-5-5") && (effort == "xhigh" || effort == "max") {
		return unchanged, reject("thinking_mode_unsupported", "disabled thinking is incompatible with this effort")
	}
	changed := false
	reason := ""
	if typ == "enabled" && cap.Mode != "adaptive" {
		req["thinking"] = map[string]any{"type": "adaptive"}
		changed = true
		reason = "legacy_budget_to_adaptive"
	} else if typ == "enabled" && cap.Mode == "adaptive" {
		// Dual-mode models accept manual extended thinking; preserve the fixed budget.
		return unchanged, nil
	}
	if decision.Decided && effort != "" && effort != "off" && effort != "none" && effort != "disabled" {
		if output == nil {
			output = map[string]any{}
		}
		if output["effort"] != effort {
			output["effort"] = effort
			req["output_config"] = output
			changed = true
			if reason == "" {
				reason = "effort_decision"
			}
		}
	}
	if !changed {
		return unchanged, nil
	}
	encoded, err := json.Marshal(req)
	if err != nil {
		return unchanged, reject("invalid_messages_body", "failed to encode Messages request")
	}
	return Result{Body: encoded, Changed: true, Reason: reason}, nil
}
func contains(values []string, value string) bool {
	for _, v := range values {
		if strings.EqualFold(v, value) {
			return true
		}
	}
	return false
}
