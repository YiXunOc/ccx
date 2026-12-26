package logger

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

// RequestLogCollection publishes the writer only after the enable setting is saved.
// The disabled proxy path uses one atomic load and does not initialize resources.
type RequestLogCollection struct {
	dir, ordinaryFile string
	mu                sync.Mutex
	sink              atomic.Pointer[FailedRequestLog]
	accepting         atomic.Bool
	closed            bool
}

func NewRequestLogCollection(dir, ordinaryFile string) *RequestLogCollection {
	return &RequestLogCollection{dir: dir, ordinaryFile: ordinaryFile}
}

// Sink snapshots the enabled state once for a new request. Requests that already
// hold the returned sink are allowed to finish even if collection is disabled.
func (l *RequestLogCollection) Sink() *FailedRequestLog {
	if !l.accepting.Load() {
		return nil
	}
	return l.sink.Load()
}

func (l *RequestLogCollection) Enable(persist func() error) error {
	return l.SetEnabled(true, persist)
}

// SetEnabled changes future request capture only. It keeps the sink open so
// in-flight requests can drain and later re-enabling can reuse the same file.
func (l *RequestLogCollection) SetEnabled(enabled bool, persist func() error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return errors.New("request log collection is shutting down")
	}
	if !enabled {
		if persist != nil {
			if err := persist(); err != nil {
				return err
			}
		}
		l.accepting.Store(false)
		return nil
	}

	sink := l.sink.Load()
	if sink == nil {
		if IsLogDisabled(l.dir) {
			return errors.New("file logging is disabled")
		}
		if strings.EqualFold(filepath.Clean(filepath.Join(l.dir, l.ordinaryFile)), filepath.Join(l.dir, requestLogFile)) {
			return errors.New("request log destination conflicts with ordinary log")
		}
		var err error
		sink, err = NewRequestLog(l.dir)
		if err != nil {
			return err
		}
	}
	if persist != nil {
		if err := persist(); err != nil {
			if l.sink.Load() != sink {
				_ = sink.Close(context.Background())
			}
			return err
		}
	}
	l.sink.Store(sink)
	l.accepting.Store(true)
	return nil
}

func (l *RequestLogCollection) Close(ctx context.Context) error {
	l.mu.Lock()
	l.closed = true
	l.accepting.Store(false)
	sink := l.sink.Load()
	l.mu.Unlock()
	if sink == nil {
		return nil
	}
	return sink.Close(ctx)
}
