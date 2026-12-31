package common

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/tidwall/gjson"
)

// visibleTextBody inspects only the prefix before the first visible delta.
// It never alters wire bytes, waits for data, or retains output after measuring.
// An unsupported frame or exhausted prefix budget makes the sample unknown.
const visibleTextPrefixLimit = 256 << 10

type visibleTextResponseKey struct{}
type visibleTextResponse struct {
	resp     *http.Response
	observer *visibleTextBody
}

func withVisibleTextResponse(ctx context.Context, resp *http.Response, b *visibleTextBody) context.Context {
	return context.WithValue(ctx, visibleTextResponseKey{}, visibleTextResponse{resp, b})
}

// ObserveDecodedVisibleText wraps only the original attempt, after the handler
// decodes it. Internally opened continuation rounds are not observed.
func ObserveDecodedVisibleText(ctx context.Context, resp *http.Response) {
	v, ok := ctx.Value(visibleTextResponseKey{}).(visibleTextResponse)
	if !ok || v.resp != resp || v.observer.ReadCloser != nil {
		return
	}
	v.observer.ReadCloser = resp.Body
	resp.Body = v.observer
}

type visibleTextBody struct {
	io.ReadCloser
	start           time.Time
	chat            bool
	line            []byte
	data            string
	dataLines       int
	readBytes       int
	endedLineWithCR bool
	stopped         bool
	ms              atomic.Int64
	terminal        atomic.Bool
	readFailed      atomic.Bool
}

func (b *visibleTextBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		b.readFailed.Store(true)
	}
	if !b.stopped && n > 0 {
		b.observe(p[:n], time.Now())
	}
	return n, err
}

func (b *visibleTextBody) completedSampleMs() int64 {
	if b.readFailed.Load() || !b.terminal.Load() {
		return 0
	}
	return b.ms.Load()
}

func (b *visibleTextBody) stop() {
	b.stopped = true
	b.line = nil
	b.data = ""
}

func (b *visibleTextBody) observe(p []byte, at time.Time) {
	if b.stopped {
		return
	}
	remaining := visibleTextPrefixLimit - b.readBytes
	if len(p) > remaining {
		p = p[:remaining]
	}
	b.readBytes += len(p)
	if b.readBytes >= visibleTextPrefixLimit {
		defer b.stop()
	}
	for len(p) > 0 {
		if b.endedLineWithCR {
			b.endedLineWithCR = false
			if p[0] == '\n' {
				p = p[1:]
				continue
			}
		}
		i := bytes.IndexAny(p, "\r\n")
		chunk := p
		if i >= 0 {
			chunk = p[:i]
		}
		if len(b.line)+len(chunk) > 64<<10 {
			b.stop()
			return
		}
		if i < 0 {
			b.line = append(b.line, chunk...)
			return
		}
		if len(b.line) > 0 {
			b.line = append(b.line, chunk...)
			chunk = b.line
		}
		if len(chunk) == 0 {
			if b.data == "[DONE]" || b.data != "" && !gjson.Valid(b.data) {
				b.stop()
				return
			}
			if b.data != "" {
				event := gjson.Parse(b.data)
				terminal, success := visibleTextTerminal(event, b.chat)
				if (!terminal || success) && b.ms.Load() == 0 && visibleTextDelta(event, b.chat) && !b.start.IsZero() && !at.Before(b.start) {
					b.ms.Store(max(int64(1), at.Sub(b.start).Milliseconds()))
				}
				if terminal {
					b.terminal.Store(success)
					b.stop()
					return
				}
			}
			b.data = ""
			b.dataLines = 0
		} else if bytes.HasPrefix(chunk, []byte("data:")) {
			b.dataLines++
			if b.dataLines > 1 {
				b.stop()
				return
			} else {
				b.data = string(bytes.TrimSpace(chunk[5:]))
			}
		}
		b.line = b.line[:0]
		b.endedLineWithCR = p[i] == '\r'
		p = p[i+1:]
	}
}

func visibleTextTerminal(event gjson.Result, chat bool) (terminal, successful bool) {
	if event.Get("error").IsObject() {
		return true, false
	}
	if chat {
		choice := event.Get("choices.0")
		if choice.Get("index").Int() != 0 {
			return false, false
		}
		reason := choice.Get("finish_reason").String()
		return reason != "", reason == "stop"
	}
	switch event.Get("type").String() {
	case "response.completed":
		status := event.Get("response.status").String()
		return true, status == "" || status == "completed"
	case "error", "response.failed", "response.incomplete":
		return true, false
	default:
		return false, false
	}
}

func visibleTextDelta(event gjson.Result, chat bool) bool {
	if event.Get("error").Exists() {
		return false
	}
	var delta gjson.Result
	if chat {
		choice := event.Get("choices.0")
		if choice.Get("index").Int() != 0 {
			return false
		}
		delta = choice.Get("delta.content")
	} else {
		if event.Get("type").String() != "response.output_text.delta" {
			return false
		}
		delta = event.Get("delta")
	}
	return delta.Type == gjson.String && strings.TrimSpace(delta.Str) != ""
}
