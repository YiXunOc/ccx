package autopilot

import (
	"bufio"
	"encoding/json"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/gjson"
)

// readProviderQualityStream consumes one upstream SSE stream, not the business
// request stream. Only a visible text event can provide a timing observation.
func readProviderQualityStream(r io.Reader, limit int64, service string, start time.Time) (text string, first *int64, code string) {
	reader := providerQualitySSEReader{r: bufio.NewReader(io.LimitReader(r, limit+1)), remaining: limit}
	var answer, data strings.Builder
	var name, messagesStopReason string
	var responses providerQualityResponsesText
	firstLine := true
	for {
		line, readCode := reader.line()
		if readCode != "" {
			if readCode != "eof" {
				return "", first, readCode
			}
			if first == nil {
				return "", nil, "no_first_content"
			}
			return "", first, "stream_incomplete"
		}
		if firstLine {
			line = strings.TrimPrefix(line, "\ufeff")
			firstLine = false
		}
		if line != "" {
			field, value, _ := strings.Cut(line, ":")
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "event":
				name = value
			case "data":
				data.WriteString(value)
				data.WriteByte('\n')
			}
			continue
		}

		payload := strings.TrimSuffix(data.String(), "\n")
		if strings.TrimSpace(payload) == "" {
			if name == "error" || name == "response.failed" {
				return "", first, "upstream_stream_failed"
			}
			if name == "response.incomplete" {
				return "", first, "stream_incomplete"
			}
			name = ""
			data.Reset()
			continue
		}
		eventAt := time.Now()
		fragments, done, failure := providerQualityEvent(service, name, payload, &messagesStopReason, &responses)
		for _, fragment := range fragments {
			if service != "responses" && service != "codex" {
				answer.WriteString(fragment)
			}
			if first == nil && strings.TrimSpace(fragment) != "" {
				ms := eventAt.Sub(start).Milliseconds()
				first = &ms
			}
		}
		if failure != "" {
			return "", first, failure
		}
		if done {
			if first == nil {
				return "", nil, "no_first_content"
			}
			if service == "responses" || service == "codex" {
				return responses.text(), first, ""
			}
			return answer.String(), first, ""
		}
		name = ""
		data.Reset()
	}
}

// CR is a complete line ending on its own. If the next byte is LF, skip
// that byte rather than waiting for it before dispatching the current event.
// Count raw bytes, including BOM and line endings, before interpreting them.
type providerQualitySSEReader struct {
	r         *bufio.Reader
	remaining int64
	skipLF    bool
}

func (r *providerQualitySSEReader) line() (string, string) {
	var line strings.Builder
	for {
		b, err := r.r.ReadByte()
		if err == io.EOF {
			return "", "eof"
		}
		if err != nil {
			return "", "response_read_failed"
		}
		if r.remaining == 0 {
			return "", "response_too_large"
		}
		r.remaining--
		if r.skipLF {
			r.skipLF = false
			if b == '\n' {
				continue
			}
		}
		if b == '\r' || b == '\n' {
			r.skipLF = b == '\r'
			return line.String(), ""
		}
		line.WriteByte(b)
	}
}

func providerQualityEvent(service, name, payload string, messagesStopReason *string, responses *providerQualityResponsesText) (text []string, done bool, code string) {
	switch name {
	case "error", "response.failed":
		return nil, false, "upstream_stream_failed"
	case "response.incomplete":
		return nil, false, "stream_incomplete"
	}
	if strings.TrimSpace(payload) == "[DONE]" {
		// A sentinel without the protocol's successful terminal is insufficient.
		return nil, false, "stream_incomplete"
	}
	if !json.Valid([]byte(payload)) || !strings.HasPrefix(strings.TrimSpace(payload), "{") {
		return nil, false, "invalid_stream_event"
	}
	e := gjson.Parse(payload)
	kind := e.Get("type").String()
	if kind == "" {
		kind = name
	}
	if kind == "error" || kind == "response.failed" || e.Get("error").IsObject() {
		return nil, false, "upstream_stream_failed"
	}
	addText := func(v gjson.Result) {
		if v.Type == gjson.String {
			text = append(text, v.Str)
		}
	}
	switch service {
	case "openai", "openai-chat", "chat":
		choice := e.Get("choices.0")
		if choice.Get("index").Int() == 0 {
			addText(choice.Get("delta.content"))
			switch choice.Get("finish_reason").String() {
			case "stop":
				done = true
			case "":
			default:
				code = "stream_incomplete"
			}
		}
	case "responses", "codex":
		switch kind {
		case "response.output_text.delta", "response.output_text.done":
			key, ok := providerQualityResponseBlockKey(e)
			if !ok {
				return nil, false, "invalid_stream_event"
			}
			if kind == "response.output_text.done" {
				return nil, false, responses.completeBlock(key, e.Get("text"))
			}
			value := e.Get("delta")
			if value.Type != gjson.String {
				return nil, false, "invalid_stream_event"
			}
			if code = responses.addDelta(key, value.Str); code == "" {
				addText(value)
			}
		case "response.completed":
			if status := e.Get("response.status").String(); status != "" && status != "completed" {
				code = "stream_incomplete"
			} else {
				code = responses.complete(e.Get("response.output"))
				done = code == ""
			}
		case "response.incomplete":
			code = "stream_incomplete"
		}
	case "claude", "messages":
		switch kind {
		case "content_block_start":
			if e.Get("content_block.type").String() == "text" {
				addText(e.Get("content_block.text"))
			}
		case "content_block_delta":
			if e.Get("delta.type").String() == "text_delta" {
				addText(e.Get("delta.text"))
			}
		case "message_start":
			*messagesStopReason = e.Get("message.stop_reason").String()
		case "message_delta":
			if reason := e.Get("delta.stop_reason").String(); reason != "" {
				*messagesStopReason = reason
			}
		case "message_stop":
			if *messagesStopReason == "end_turn" || *messagesStopReason == "stop_sequence" {
				done = true
			} else {
				code = "stream_incomplete"
			}
		}
	case "gemini":
		candidate := e.Get("candidates.0")
		if candidate.Get("index").Int() == 0 {
			for _, part := range candidate.Get("content.parts").Array() {
				if !part.Get("thought").Bool() {
					addText(part.Get("text"))
				}
			}
			switch candidate.Get("finishReason").String() {
			case "STOP":
				done = true
			case "":
			default:
				code = "stream_incomplete"
			}
		}
	}
	return text, done, code
}

type providerQualityResponseBlock struct{ output, content int }

// Some compatible endpoints omit both indexes for a single visible block.
// Keep it separate from explicit (0,0) until unambiguous reconciliation.
var providerQualityUnindexedBlock = providerQualityResponseBlock{-1, -1}

func providerQualityResponseBlockKey(event gjson.Result) (providerQualityResponseBlock, bool) {
	o, c := event.Get("output_index"), event.Get("content_index")
	if !o.Exists() && !c.Exists() {
		return providerQualityUnindexedBlock, true
	}
	if o.Type != gjson.Number || c.Type != gjson.Number {
		return providerQualityResponseBlock{}, false
	}
	out, errOut := strconv.Atoi(o.Raw)
	content, errContent := strconv.Atoi(c.Raw)
	return providerQualityResponseBlock{out, content}, errOut == nil && errContent == nil && out >= 0 && content >= 0
}

type providerQualityResponseBlockText struct {
	deltas strings.Builder
	done   *string
}

func (b *providerQualityResponseBlockText) finalText() string {
	if b.done != nil {
		return *b.done
	}
	return b.deltas.String()
}

func (b *providerQualityResponseBlockText) matches(snapshot string) bool {
	if b.done != nil {
		return snapshot == *b.done
	}
	return strings.HasPrefix(snapshot, b.deltas.String())
}

type providerQualityResponsesText struct {
	blocks   map[providerQualityResponseBlock]*providerQualityResponseBlockText
	snapshot map[providerQualityResponseBlock]string
}

func (r *providerQualityResponsesText) block(key providerQualityResponseBlock) *providerQualityResponseBlockText {
	if r.blocks == nil {
		r.blocks = make(map[providerQualityResponseBlock]*providerQualityResponseBlockText)
	}
	block := r.blocks[key]
	if block == nil {
		block = &providerQualityResponseBlockText{}
		r.blocks[key] = block
	}
	return block
}

func (r *providerQualityResponsesText) addDelta(key providerQualityResponseBlock, text string) string {
	if text == "" {
		return ""
	}
	block := r.block(key)
	if block.done != nil {
		return "stream_snapshot_mismatch"
	}
	block.deltas.WriteString(text)
	return ""
}

func (r *providerQualityResponsesText) completeBlock(key providerQualityResponseBlock, value gjson.Result) string {
	if value.Type != gjson.String {
		return "invalid_stream_event"
	}
	block := r.block(key)
	if !block.matches(value.Str) {
		return "stream_snapshot_mismatch"
	}
	block.done = &value.Str
	return ""
}

func (r *providerQualityResponsesText) complete(output gjson.Result) string {
	if !output.Exists() {
		return ""
	}
	if !output.IsArray() {
		return "invalid_stream_event"
	}
	snapshot := make(map[providerQualityResponseBlock]string)
	for out, item := range output.Array() {
		if item.Get("type").String() != "message" {
			continue
		}
		if role := item.Get("role").String(); role != "" && role != "assistant" {
			continue
		}
		for content, part := range item.Get("content").Array() {
			if part.Get("type").String() != "output_text" {
				continue
			}
			value := part.Get("text")
			if value.Type != gjson.String {
				return "invalid_stream_event"
			}
			snapshot[providerQualityResponseBlock{out, content}] = value.Str
		}
	}
	for key, block := range r.blocks {
		text, ok := snapshot[key]
		if key == providerQualityUnindexedBlock && len(r.blocks) == 1 && len(snapshot) == 1 {
			for _, only := range snapshot {
				text, ok = only, true
			}
		}
		if !ok || !block.matches(text) {
			return "stream_snapshot_mismatch"
		}
	}
	r.snapshot = snapshot
	return ""
}

func (r *providerQualityResponsesText) text() string {
	blocks := r.snapshot
	if blocks == nil {
		blocks = make(map[providerQualityResponseBlock]string, len(r.blocks))
		for key, block := range r.blocks {
			blocks[key] = block.finalText()
		}
	}
	keys := make([]providerQualityResponseBlock, 0, len(blocks))
	for key := range blocks {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].output != keys[j].output {
			return keys[i].output < keys[j].output
		}
		return keys[i].content < keys[j].content
	})
	var joined strings.Builder
	for _, key := range keys {
		joined.WriteString(blocks[key])
	}
	return joined.String()
}
