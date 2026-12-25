package logger

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"gopkg.in/natefinch/lumberjack.v2"
)

const failedLogBytes = 64 << 20

type failedLogJob struct {
	size    int64
	record  func() any
	release func()
}

// FailedRequestLog has its own output and lifecycle. It never falls back to app.log.
type FailedRequestLog struct {
	writer      io.WriteCloser
	jobs        chan failedLogJob
	done        chan struct{}
	mu          sync.Mutex
	closed      bool
	queued      int64
	snapshots   atomic.Int64
	dropped     atomic.Uint64
	lastWarning atomic.Int64
}

const requestLogFile = "request-logs.jsonl"

func NewRequestLog(dir string) (*FailedRequestLog, error) {
	if IsLogDisabled(dir) {
		return nil, nil
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	name := filepath.Join(dir, requestLogFile)
	// lumberjack preserves the active file mode when rotating. Do not accept
	// a pre-existing non-regular destination (including a symlink).
	if info, err := os.Lstat(name); err == nil {
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("diagnostic log destination is not a regular file")
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err := f.Chmod(0600); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	return newFailedRequestLog(&lumberjack.Logger{Filename: name, MaxSize: 100, MaxAge: 7, MaxBackups: 5}), nil
}

func newFailedRequestLog(w io.WriteCloser) *FailedRequestLog {
	l := &FailedRequestLog{writer: w, jobs: make(chan failedLogJob, 64), done: make(chan struct{})}
	go l.run()
	return l
}

func (l *FailedRequestLog) ReserveSnapshot(n int) bool {
	if l.snapshots.Add(int64(n)) <= failedLogBytes {
		return true
	}
	l.ReleaseSnapshot(n)
	l.noteDrop("snapshot_budget")
	return false
}

func (l *FailedRequestLog) ReleaseSnapshot(n int) { l.snapshots.Add(-int64(n)) }

// Enqueue takes ownership of record and release only on success. No I/O or
// waiting for the worker is performed on the request path.
func (l *FailedRequestLog) Enqueue(size int, record func() any, release func()) bool {
	l.mu.Lock()
	if !l.closed && l.queued+int64(size) <= failedLogBytes {
		select {
		case l.jobs <- failedLogJob{int64(size), record, release}:
			l.queued += int64(size)
			l.mu.Unlock()
			return true
		default:
		}
	}
	l.mu.Unlock()
	l.noteDrop("queue_unavailable")
	return false
}

func (l *FailedRequestLog) noteDrop(reason string) {
	count := l.dropped.Add(1)
	now, prev := time.Now().Unix(), l.lastWarning.Load()
	if now-prev >= 60 && l.lastWarning.CompareAndSwap(prev, now) {
		// Ordinary logs contain only a fixed reason, never customer data or I/O errors.
		go log.Printf("[FailedRequestLog] capture dropped: reason=%s total=%d", reason, count)
	}
}

func (l *FailedRequestLog) run() {
	defer close(l.done)
	defer l.writer.Close()
	enc := json.NewEncoder(l.writer)
	enc.SetEscapeHTML(false)
	for job := range l.jobs {
		func() {
			defer func() {
				if recover() != nil {
					l.noteDrop("encode_panic")
				}
			}()
			if err := enc.Encode(job.record()); err != nil {
				l.noteDrop("write_failed")
			}
		}()
		job.release()
		l.mu.Lock()
		l.queued -= job.size
		l.mu.Unlock()
	}
}

func (l *FailedRequestLog) Close(ctx context.Context) error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	if !l.closed {
		l.closed = true
		close(l.jobs)
	}
	l.mu.Unlock()
	select {
	case <-l.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
