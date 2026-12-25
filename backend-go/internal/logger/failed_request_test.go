package logger

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"gopkg.in/natefinch/lumberjack.v2"
)

type failingDiagnosticWriter struct{ started, unblock chan struct{} }

func (w *failingDiagnosticWriter) Write([]byte) (int, error) {
	select {
	case <-w.started:
	default:
		close(w.started)
	}
	<-w.unblock
	return 0, errors.New("fixture write failure")
}
func (w *failingDiagnosticWriter) Close() error { return nil }

func TestFailedRequestLogQueueAndDrain(t *testing.T) {
	w := &failingDiagnosticWriter{make(chan struct{}), make(chan struct{})}
	sink := newFailedRequestLog(w)
	t.Cleanup(func() {
		select {
		case <-w.unblock:
		default:
			close(w.unblock)
		}
		_ = sink.Close(context.Background())
	})
	if !sink.ReserveSnapshot(128) {
		t.Fatal("snapshot reservation failed")
	}
	if !sink.Enqueue(failedLogBytes, func() any { return 1 }, func() { sink.ReleaseSnapshot(128) }) {
		t.Fatal("first write not accepted")
	}
	select {
	case <-w.started:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	if sink.Enqueue(1, func() any { return 2 }, func() {}) {
		t.Fatal("in-flight write exceeded byte budget")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := sink.Close(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("close = %v", err)
	}
	close(w.unblock)
	if err := sink.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sink.snapshots.Load() != 0 || sink.dropped.Load() != 2 {
		t.Fatalf("snapshots=%d drops=%d", sink.snapshots.Load(), sink.dropped.Load())
	}
}

func TestFailedRequestLogPrivateRotation(t *testing.T) {
	dir := t.TempDir()
	sink, err := NewFailedRequestLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sink.Close(context.Background()) })
	for i := 0; i < 2; i++ {
		if !sink.Enqueue(32, func() any { return map[string]int{"fixture": 1} }, func() {}) {
			t.Fatal("enqueue failed")
		}
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "failed-requests.jsonl")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatalf("mode=%o", info.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "{\"fixture\":1}\n{\"fixture\":1}\n" {
		t.Fatal("records are not JSONL")
	}
	if off, err := NewFailedRequestLog("none"); err != nil || off != nil {
		t.Fatalf("disabled directory: sink=%v err=%v", off, err)
	}
}

func TestFailedRequestLogArchivePermissions(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "failed-requests.jsonl")
	sink := newFailedRequestLog(&lumberjack.Logger{Filename: path, MaxSize: 1, MaxBackups: 2, MaxAge: 7})
	t.Cleanup(func() { _ = sink.Close(context.Background()) })
	payload := strings.Repeat("x", 600<<10)
	for i := 0; i < 2; i++ {
		if !sink.Enqueue(len(payload), func() any { return payload }, func() {}) {
			t.Fatal("enqueue failed")
		}
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	archives, err := filepath.Glob(filepath.Join(dir, "failed-requests-*.jsonl"))
	if err != nil || len(archives) != 1 {
		t.Fatalf("expected one archive: %v %v", archives, err)
	}
	for _, path := range append(archives, path) {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
			t.Fatalf("mode=%o", info.Mode().Perm())
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var got string
		if err := json.Unmarshal(data, &got); err != nil || got != payload {
			t.Fatal("rotated record was corrupted")
		}
	}
}
