package rawarchive

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"
)

// Body wraps a single pass through an existing reader, without consuming it
// in advance. Close is forwarded immediately so it can unblock a pending Read.
type Body struct {
	body       io.ReadCloser
	stream     *Stream
	status     int
	terminalMu sync.Mutex
	reads      atomic.Int32
	done       bool
	seen       bool
}

func ObserveBody(body io.ReadCloser, stream *Stream, status int) *Body {
	return &Body{body: body, stream: stream, status: status}
}

func (b *Body) Read(p []byte) (int, error) {
	b.reads.Add(1)
	n, err := b.body.Read(p)
	b.terminalMu.Lock()
	defer b.terminalMu.Unlock()
	defer b.reads.Add(-1)
	if b.done {
		return n, err
	}
	b.seen = true
	b.stream.Append(p[:n])
	if err != nil {
		terminal := "read_error"
		if errors.Is(err, io.EOF) {
			terminal = "eof"
		}
		b.finishLocked(terminal)
	}
	return n, err
}
func (b *Body) Close() error {
	err := b.body.Close()
	b.Finish()
	return err
}

// Finish records that the owner stopped reading, without draining or closing.
func (b *Body) Finish() {
	b.terminalMu.Lock()
	defer b.terminalMu.Unlock()
	if b.done {
		return
	}
	terminal := "closed_unread"
	if b.seen {
		terminal = "closed_before_eof"
	}
	if b.reads.Load() != 0 {
		if b.stream != nil {
			b.stream.markLoss("concurrent_close")
		}
		terminal = "closed_during_read"
	}
	b.finishLocked(terminal)
}
func (b *Body) finishLocked(terminal string) { b.done = true; b.stream.Finish(terminal, b.status) }

// MarkOpaqueRetry prevents a transport's internally replayed body from
// being represented as a complete single wire attempt.
func (s *Stream) MarkOpaqueRetry() {
	if s != nil {
		s.markLoss("opaque_transport_retry")
	}
}
