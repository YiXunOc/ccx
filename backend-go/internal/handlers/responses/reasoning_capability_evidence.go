package responses

import (
	"encoding/json"
	"strings"

	"github.com/BenedictKing/ccx/internal/types"
)

// isExplicitReasoningUnsupportedError accepts only a structured, parameter-specific refusal.
func isExplicitReasoningUnsupportedError(body string) bool {
	var payload map[string]interface{}
	if json.Unmarshal([]byte(body), &payload) != nil {
		return false
	}
	errObj, _ := payload["error"].(map[string]interface{})
	code, _ := errObj["code"].(string)
	param, _ := errObj["param"].(string)
	return code == "unsupported_parameter" && strings.EqualFold(param, "reasoning")
}

// hasResponsesReasoningEvidence recognizes explicit Responses reasoning output only.
func hasResponsesReasoningEvidence(event string) bool {
	for _, line := range strings.Split(event, "\n") {
		raw, ok := extractSSEDataLine(line)
		if !ok {
			continue
		}
		var data map[string]interface{}
		if json.Unmarshal([]byte(raw), &data) != nil {
			continue
		}
		typ, _ := data["type"].(string)
		switch typ {
		case "response.reasoning_summary_text.delta", "response.reasoning_text.delta":
			if text, ok := data["delta"].(string); ok && strings.TrimSpace(text) != "" {
				return true
			}
		case "response.output_item.done":
			item, _ := data["item"].(map[string]interface{})
			if item["type"] == "reasoning" {
				return true
			}
		case "response.completed", "response.incomplete":
			response, _ := data["response"].(map[string]interface{})
			output, _ := response["output"].([]interface{})
			for _, rawItem := range output {
				item, _ := rawItem.(map[string]interface{})
				if item["type"] == "reasoning" {
					return true
				}
			}
		}
	}
	return false
}

func responsesOutputHasReasoning(items []types.ResponsesItem) bool {
	for _, item := range items {
		if item.Type == "reasoning" {
			return true
		}
	}
	return false
}
