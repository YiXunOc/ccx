package rawarchive

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestStorePreservesBytesAndPublishesOnlyAfterFinish(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raw")
	store, err := Open(Options{Directory: dir, Protocols: "chat"})
	if err != nil {
		t.Fatal(err)
	}
	if store.Start("ignored", "messages") != nil {
		t.Fatal("protocol filter ignored")
	}
	s := store.Start("correlation-1", "chat").Stream(StreamInfo{Boundary: UpstreamResponse, TransportID: "transport-1"})
	first := []byte("data: {\"args\":\"a\"}\r\n\r\n")
	last := []byte("data: [DONE]\n\n\x00\xff")
	want := append(bytes.Clone(first), last...)
	s.Append(first)
	clear(first)
	s.Append(last)
	clear(last)
	s.Finish("eof", 200)
	if err := store.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) != 1 {
		t.Fatalf("manifests: %v", files)
	}
	raw, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if !m.Complete || m.SavedBytes != int64(len(want)) || m.CorrelationID != "correlation-1" || m.Terminal != "eof" {
		t.Fatalf("manifest: %+v", m)
	}
	got, err := os.ReadFile(filepath.Join(dir, m.Body))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("body differs: %x (%v)", got, err)
	}
	for _, name := range []string{files[0], filepath.Join(dir, m.Body)} {
		info, _ := os.Stat(name)
		if info.Mode().Perm()&0077 != 0 {
			t.Fatalf("permissions: %v", info.Mode())
		}
	}
}

func TestArchiveQueueRejectsWithoutWaiting(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raw")
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	store, err := open(Options{Directory: dir, Protocols: "*", queueDepth: 1}, func() { once.Do(func() { close(entered); <-release }) })
	if err != nil {
		t.Fatal(err)
	}
	defer func() { close(release); _ = store.Close(context.Background()) }()
	s := store.Start("request", "chat").Stream(StreamInfo{Boundary: ClientResponse})
	s.Append([]byte("first"))
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	done := make(chan struct{})
	go func() { s.Append([]byte("second")); s.Append([]byte("third")); s.Finish("finished", 200); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("archive blocked on writer")
	}
	if store.Stats().QueueDropped == 0 {
		t.Fatal("queue loss was not observable")
	}
}

func TestArchiveShutdownLeavesOpenStreamIncomplete(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raw")
	store, err := Open(Options{Directory: dir, Protocols: "chat"})
	if err != nil {
		t.Fatal(err)
	}
	s := store.Start("interrupted", "chat").Stream(StreamInfo{Boundary: ClientResponse})
	s.Append([]byte("received prefix"))
	if err = store.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	entries, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(entries) != 1 {
		t.Fatalf("entries=%v", entries)
	}
	b, err := os.ReadFile(entries[0])
	if err != nil {
		t.Fatal(err)
	}
	var m Manifest
	if err = json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	if m.Complete || m.Terminal != "shutdown" || m.SavedBytes != 15 {
		t.Fatalf("manifest: %+v", m)
	}
}

func TestArchiveDiskFailureCannotPublishComplete(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raw")
	var store *Store
	var once sync.Once
	store, err := open(Options{Directory: dir, Protocols: "*"}, func() { once.Do(func() { _ = store.root.Close() }) })
	if err != nil {
		t.Fatal(err)
	}
	s := store.Start("request", "chat").Stream(StreamInfo{Boundary: ClientResponse})
	s.Append([]byte("data: hi\n\n"))
	s.Finish("finished", 200)
	if err := store.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.Stats().WriteFailed == 0 {
		t.Fatal("disk loss was not observable")
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) != 0 {
		t.Fatalf("published manifest despite loss: %v", files)
	}
}
