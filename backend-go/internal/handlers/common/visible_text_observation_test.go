package common

import (
	"io"
	"strings"
	"testing"
	"time"
)

func TestVisibleTextObservationSeparatesSSETiming(t *testing.T) {
	start := time.Unix(500, 0)
	for _, tt := range []struct {
		chat         bool
		early, frame string
	}{
		{true, `data: {"choices":[{"index":0,"delta":{"reasoning_content":"thinking"}}]}`, `data: {"choices":[{"index":0,"delta":{"content":"visible"}}]}`},
		{false, `data: {"type":"response.function_call_arguments.delta","delta":"tool"}`, `data: {"type":"response.output_text.delta","delta":"visible"}`},
	} {
		b := visibleTextBody{start: start, chat: tt.chat}
		b.observe([]byte(tt.early+"\r\n\r\n"), start.Add(time.Second))
		if b.ms.Load() != 0 {
			t.Fatal("recorded non-text event")
		}
		b.observe([]byte(tt.frame[:10]), start.Add(2*time.Second))
		b.observe([]byte(tt.frame[10:]+"\r\n"), start.Add(3*time.Second))
		if b.ms.Load() != 0 {
			t.Fatal("recorded before complete frame")
		}
		b.observe([]byte("\r"), start.Add(4*time.Second))
		if b.ms.Load() != 4000 {
			t.Fatalf("wrong frame clock: %d", b.ms.Load())
		}
		b.observe([]byte(tt.frame+"\n\n"), start.Add(5*time.Second))
		if b.ms.Load() != 4000 {
			t.Fatal("later visible event overwrote first")
		}
		raw := tt.frame + "\n\n"
		wrapped := &visibleTextBody{ReadCloser: io.NopCloser(strings.NewReader(raw)), start: time.Now(), chat: tt.chat}
		buf, err := io.ReadAll(wrapped)
		if err != nil || string(buf) != raw {
			t.Fatalf("wire bytes changed: %s, %v", buf, err)
		}
	}
}

func TestVisibleTextObservationDoesNotGuessAfterUnsupportedPrefix(t *testing.T) {
	start := time.Unix(500, 0)
	for _, prefix := range []string{
		"data: {}\ndata: {}\n\n",
		"data: {{{\n\n",
		"data: [DONE]\n\n",
		strings.Repeat(": keepalive\n\n", visibleTextPrefixLimit/13+1),
	} {
		b := visibleTextBody{start: start}
		b.observe([]byte(prefix+"data: {\"type\":\"response.output_text.delta\",\"delta\":\"not evidence\"}\n\n"), start.Add(time.Second))
		if !b.stopped || b.ms.Load() != 0 {
			t.Fatal("incomplete or untrusted prefix produced a timing sample")
		}
	}
}
