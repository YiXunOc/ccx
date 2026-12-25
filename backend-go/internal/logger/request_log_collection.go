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
	closed            bool
}

func NewRequestLogCollection(dir, ordinaryFile string) *RequestLogCollection {
	return &RequestLogCollection{dir: dir, ordinaryFile: ordinaryFile}
}

func (l *RequestLogCollection) Sink() *FailedRequestLog { return l.sink.Load() }

func (l *RequestLogCollection) Enable(persist func() error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return errors.New("request log collection is shutting down")
	}
	if l.Sink() != nil {
		return persist()
	}
	if IsLogDisabled(l.dir) {
		return errors.New("file logging is disabled")
	}
	if strings.EqualFold(filepath.Clean(filepath.Join(l.dir, l.ordinaryFile)), filepath.Join(l.dir, requestLogFile)) {
		return errors.New("request log destination conflicts with ordinary log")
	}
	sink, err := NewRequestLog(l.dir)
	if err != nil {
		return err
	}
	if err := persist(); err != nil {
		_ = sink.Close(context.Background())
		return err
	}
	l.sink.Store(sink)
	return nil
}

func (l *RequestLogCollection) Close(ctx context.Context) error {
	l.mu.Lock()
	l.closed = true
	sink := l.Sink()
	l.mu.Unlock()
	return sink.Close(ctx)
}
