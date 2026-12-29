package logger

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/BenedictKing/ccx/internal/rawarchive"
)

const RequestArchiveDirectory = "request-raw"

// RequestCapture is one admission snapshot for both the index and raw archive.
type RequestCapture struct {
	Sink    *FailedRequestLog
	Archive *rawarchive.Store
}

// RequestLogCollection publishes both writers only after the setting is saved.
type RequestLogCollection struct {
	dir, ordinaryFile string
	mu                sync.Mutex
	active            atomic.Pointer[RequestCapture]
	sink              *FailedRequestLog
	archive           *rawarchive.Store
	closed            bool
}

func NewRequestLogCollection(dir, ordinaryFile string) *RequestLogCollection {
	return &RequestLogCollection{dir: dir, ordinaryFile: ordinaryFile}
}

func (l *RequestLogCollection) Capture() RequestCapture {
	if capture := l.active.Load(); capture != nil {
		return *capture
	}
	return RequestCapture{}
}

func (l *RequestLogCollection) Sink() *FailedRequestLog { return l.Capture().Sink }

func (l *RequestLogCollection) archiveOptions() (rawarchive.Options, error) {
	if IsLogDisabled(l.dir) {
		return rawarchive.Options{}, errors.New("file logging is disabled")
	}
	dir, err := filepath.Abs(l.dir)
	if err != nil {
		return rawarchive.Options{}, err
	}
	opts, err := rawarchive.CollectionOptions(filepath.Join(dir, RequestArchiveDirectory))
	if err != nil {
		return rawarchive.Options{}, err
	}
	for _, path := range []string{dir, filepath.Join(dir, l.ordinaryFile), filepath.Join(dir, requestLogFile)} {
		if strings.EqualFold(filepath.Clean(opts.Directory), filepath.Clean(path)) {
			return rawarchive.Options{}, errors.New("archive directory conflicts with log destination")
		}
	}
	return opts, nil
}

// MaintainExisting retains the expiry worker across restarts with capture off.
// It does not create an archive directory or admit requests.
func (l *RequestLogCollection) MaintainExisting() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.archive != nil || IsLogDisabled(l.dir) {
		return nil
	}
	opts, err := l.archiveOptions()
	if err != nil {
		return err
	}
	if _, err := os.Lstat(opts.Directory); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	l.archive, err = rawarchive.Open(opts)
	return err
}

// SetEnabled changes admission for new requests. Existing snapshots stay valid.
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
		l.active.Store(nil)
		return nil
	}

	opts, err := l.archiveOptions()
	if err != nil {
		return err
	}
	if strings.EqualFold(filepath.Clean(filepath.Join(l.dir, l.ordinaryFile)), filepath.Join(l.dir, requestLogFile)) {
		return errors.New("request log destination conflicts with ordinary log")
	}
	if l.archive == nil {
		l.archive, err = rawarchive.Open(opts)
		if err != nil {
			return err
		}
	}
	if err := l.archive.CheckWritable(); err != nil {
		return err
	}
	if l.sink == nil {
		l.sink, err = NewRequestLog(l.dir)
		if err != nil {
			return err
		}
	}
	if persist != nil {
		if err := persist(); err != nil {
			return err
		}
	}
	l.active.Store(&RequestCapture{Sink: l.sink, Archive: l.archive})
	return nil
}

func (l *RequestLogCollection) Close(ctx context.Context) error {
	l.mu.Lock()
	l.closed = true
	l.active.Store(nil)
	sink, archive := l.sink, l.archive
	l.mu.Unlock()
	var sinkErr error
	if sink != nil {
		sinkErr = sink.Close(ctx)
	}
	return errors.Join(sinkErr, archive.Close(ctx))
}
