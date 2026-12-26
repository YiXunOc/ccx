package logger

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRequestLogCollectionDisablePreservesInFlightAndCanResume(t *testing.T) {
	dir := t.TempDir()
	c := NewRequestLogCollection(dir, "app.log")
	defer c.Close(context.Background())
	if err := c.SetEnabled(true, nil); err != nil {
		t.Fatal(err)
	}
	captured := c.Sink()
	if captured == nil {
		t.Fatal("no active sink")
	}
	saveErr := errors.New("save failed")
	if err := c.SetEnabled(false, func() error { return saveErr }); !errors.Is(err, saveErr) || c.Sink() != captured {
		t.Fatal("failed save changed collection state")
	}
	if err := c.SetEnabled(false, nil); err != nil || c.Sink() != nil {
		t.Fatal("new requests can still capture")
	}
	if !captured.Enqueue(32, func() any { return "in-flight" }, func() {}) {
		t.Fatal("in-flight capture was rejected")
	}
	if err := c.SetEnabled(true, nil); err != nil || c.Sink() != captured {
		t.Fatal("resume did not reuse writer")
	}
	if !c.Sink().Enqueue(32, func() any { return "resumed" }, func() {}) {
		t.Fatal("resumed capture was rejected")
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "request-logs.jsonl"))
	if err != nil || strings.TrimSpace(string(data)) != "\"in-flight\"\n\"resumed\"" {
		t.Fatalf("unexpected records %q: %v", data, err)
	}
}
