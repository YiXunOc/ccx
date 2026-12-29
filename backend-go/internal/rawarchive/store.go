// Package rawarchive records the exact application bytes already read/written
// by the proxy. It never performs filesystem I/O on the request path.
package rawarchive

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	ClientRequest    = "client_request"
	ClientResponse   = "client_response"
	UpstreamRequest  = "upstream_request"
	UpstreamResponse = "upstream_response"
	maxQueuedBytes   = 32 << 20
	manifestBudget   = 4096
)

type Options struct {
	Directory  string
	Protocols  string // comma-separated ingress protocol names, or *
	MaxBytes   int64
	MaxStreams int
	Retention  time.Duration
	queueDepth int
}

type StreamInfo struct {
	Boundary         string `json:"boundary"`
	AttemptID        string `json:"attempt_id,omitempty"`
	TransportID      string `json:"transport_id,omitempty"`
	Encoding         string `json:"content_encoding,omitempty"`
	AutoUncompressed bool   `json:"http_auto_uncompressed,omitempty"`
}

type Manifest struct {
	StreamInfo
	Version         int       `json:"version"`
	CorrelationID   string    `json:"correlation_id"`
	Protocol        string    `json:"protocol"`
	Started         time.Time `json:"started"`
	Body            string    `json:"body"`
	ObservedBytes   int64     `json:"observed_bytes"`
	SavedBytes      int64     `json:"saved_bytes"`
	Complete        bool      `json:"complete"`
	Terminal        string    `json:"terminal"`
	Status          int       `json:"http_status,omitempty"`
	Loss            string    `json:"loss,omitempty"`
	MessageType     int       `json:"websocket_message_type,omitempty"`
	MessageSequence uint64    `json:"websocket_message_sequence,omitempty"`
}

type Stats struct{ QueueDropped, WriteFailed, QuotaDropped uint64 }
type storeCounters struct {
	queue, write, quota atomic.Uint64
	lastWarning         atomic.Int64
}

type Store struct {
	opts      Options
	root      *os.Root
	prefix    string
	protocols map[string]bool
	seq       atomic.Uint64
	active    atomic.Int64
	queued    atomic.Int64
	gate      sync.RWMutex // enqueue vs shutdown; never held for I/O
	closed    bool
	jobs      chan job
	done      chan struct{}
	counters  storeCounters
	beforeJob func()
}

type job struct {
	stream *Stream
	data   []byte
}
type ending struct {
	terminal string
	status   int
}
type Session struct {
	store                 *Store
	correlation, protocol string
}
type Stream struct {
	store    *Store
	id       string
	manifest Manifest
	observed atomic.Int64
	pending  atomic.Int64
	loss     atomic.Pointer[string]
	end      atomic.Pointer[ending]
}

func Open(opts Options) (*Store, error) { return open(opts, nil) }
func open(opts Options, beforeJob func()) (*Store, error) {
	if opts.Directory == "" || !filepath.IsAbs(opts.Directory) || strings.TrimSpace(opts.Protocols) == "" {
		return nil, errors.New("absolute archive directory and protocol scope required")
	}
	if opts.MaxBytes <= 0 {
		opts.MaxBytes = 1 << 30
	}
	if opts.MaxStreams <= 0 {
		opts.MaxStreams = 2048
	}
	if opts.Retention <= 0 {
		opts.Retention = 24 * time.Hour
	}
	if opts.queueDepth <= 0 {
		opts.queueDepth = 128
	}
	if err := os.MkdirAll(opts.Directory, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(opts.Directory)
	if err != nil || !info.IsDir() || (runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0) {
		return nil, errors.New("archive directory must be private and must not be a symlink")
	}
	root, err := os.OpenRoot(opts.Directory)
	if err != nil {
		return nil, err
	}
	var id [16]byte
	if _, err = rand.Read(id[:]); err != nil {
		_ = root.Close()
		return nil, err
	}
	s := &Store{opts: opts, root: root, prefix: "ccxraw-" + hex.EncodeToString(id[:]) + "-", protocols: map[string]bool{}, jobs: make(chan job, opts.queueDepth), done: make(chan struct{}), beforeJob: beforeJob}
	for p := range strings.SplitSeq(opts.Protocols, ",") {
		if p = strings.TrimSpace(p); p != "" {
			s.protocols[p] = true
		}
	}
	go s.run()
	return s, nil
}

// CheckWritable probes the private directory on the management path, not on a proxy request.
func (s *Store) CheckWritable() error {
	id := s.prefix + strconv.FormatUint(s.seq.Add(1), 10) + ".tmp"
	f, err := s.root.OpenFile(id, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	return errors.Join(f.Close(), s.root.Remove(id))
}

func (s *Store) Matches(protocol string) bool {
	return s != nil && (s.protocols["*"] || s.protocols[protocol])
}

func (s *Store) Start(correlation, protocol string) *Session {
	if !s.Matches(protocol) {
		return nil
	}
	return &Session{store: s, correlation: correlation, protocol: protocol}
}
func (s *Session) CorrelationID() string {
	if s == nil {
		return ""
	}
	return s.correlation
}
func (s *Session) NewID() string                  { return s.store.prefix + strconv.FormatUint(s.store.seq.Add(1), 10) }
func (s *Session) Stream(info StreamInfo) *Stream { return s.newStream(info, 0, 0) }
func (s *Session) Message(info StreamInfo, kind int, sequence uint64, b []byte, terminal string) {
	stream := s.newStream(info, kind, sequence)
	stream.Append(b)
	stream.Finish(terminal, 0)
}
func (s *Session) UnobservableMessage(info StreamInfo, kind int, sequence uint64, terminal string) {
	v := s.newStream(info, kind, sequence)
	if v != nil {
		v.markLoss("unobservable_message")
		v.Finish(terminal, 0)
	}
}
func (s *Session) newStream(info StreamInfo, kind int, sequence uint64) *Stream {
	if s == nil {
		return nil
	}
	st := s.store
	if st.active.Add(1) > int64(st.opts.MaxStreams) {
		st.active.Add(-1)
		st.note("quota")
		return nil
	}
	v := &Stream{store: st, id: s.NewID(), manifest: Manifest{StreamInfo: info, Version: 1, CorrelationID: s.correlation, Protocol: s.protocol, Started: time.Now().UTC(), MessageType: kind, MessageSequence: sequence}}
	// Register before recording any bytes, so even empty/unread streams are represented.
	if !st.enqueue(job{stream: v}) {
		st.active.Add(-1)
		st.note("queue")
		return nil
	}
	return v
}

// Append copies only after reserving a bounded number of outstanding bytes.
// Callers must serialize Append calls for a given stream in observation order.
func (s *Stream) Append(p []byte)       { s.append(p, "", len(p)) }
func (s *Stream) AppendString(p string) { s.append(nil, p, len(p)) }

func (s *Stream) append(p []byte, text string, length int) {
	if s == nil || length == 0 {
		return
	}
	s.observed.Add(int64(length))
	if s.loss.Load() != nil || s.end.Load() != nil {
		return
	}
	n := int64(length)
	if s.store.queued.Add(n) > maxQueuedBytes {
		s.store.queued.Add(-n)
		s.markLoss("queue")
		return
	}
	s.pending.Add(1)
	if p == nil {
		p = []byte(text)
	} else {
		p = bytes.Clone(p)
	}
	if !s.store.enqueue(job{stream: s, data: p}) {
		s.markLoss("queue")
		s.pending.Add(-1)
		s.store.queued.Add(-n)
	}
}

// HoldPublication keeps a stream provisional until its transport returns.
// This covers an opaque retry discovered after the original body reached EOF.
func (s *Stream) HoldPublication() func() {
	s.pending.Add(1)
	return func() { s.pending.Add(-1) }
}

func (s *Stream) Finish(terminal string, status int) {
	if s == nil {
		return
	}
	if s.end.CompareAndSwap(nil, &ending{terminal, status}) {
		// Wake a quiet worker. A full queue already guarantees a wakeup, and
		// the ticker also finalizes without relying on a successfully queued signal.
		_ = s.store.enqueue(job{})
	}
}
func (s *Stream) markLoss(reason string) {
	if s.loss.CompareAndSwap(nil, &reason) {
		s.store.note(reason)
	}
}
func (s *Store) enqueue(j job) bool {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed {
		return false
	}
	select {
	case s.jobs <- j:
		return true
	default:
		return false
	}
}
func (s *Store) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.gate.Lock()
	if !s.closed {
		s.closed = true
		close(s.jobs)
	}
	s.gate.Unlock()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s *Store) Stats() Stats {
	if s == nil {
		return Stats{}
	}
	return Stats{s.counters.queue.Load(), s.counters.write.Load(), s.counters.quota.Load()}
}
func (s *Store) note(reason string) {
	switch reason {
	case "queue":
		s.counters.queue.Add(1)
	case "quota":
		s.counters.quota.Add(1)
	default:
		s.counters.write.Add(1)
	}
	now := time.Now().Unix()
	last := s.counters.lastWarning.Load()
	if now-last >= 60 && s.counters.lastWarning.CompareAndSwap(last, now) {
		go func() {
			n := s.Stats()
			log.Printf("[RawArchive] capture loss: reason=%s queue=%d quota=%d io=%d", reason, n.QueueDropped, n.QuotaDropped, n.WriteFailed)
		}()
	}
}

type diskStream struct {
	saved    int64
	reserved bool
	halted   bool
}
type worker struct {
	s      *Store
	live   map[*Stream]*diskStream
	used   int64
	files  int
	usable bool
}

func (s *Store) run() {
	defer close(s.done)
	defer s.root.Close()
	w := worker{s: s, live: map[*Stream]*diskStream{}}
	w.recount()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	cleanup := time.NewTicker(time.Minute)
	defer cleanup.Stop()
	for {
		select {
		case j, ok := <-s.jobs:
			if !ok {
				w.finish(true)
				return
			}
			if s.beforeJob != nil {
				s.beforeJob()
			}
			if v := j.stream; v != nil {
				if j.data == nil {
					d := &diskStream{}
					w.live[v] = d
					if !w.usable {
						v.markLoss("io")
					} else if w.files+2 > s.opts.MaxStreams*2 || w.used+manifestBudget > s.opts.MaxBytes {
						v.markLoss("quota")
					} else {
						d.reserved = true
						w.used += manifestBudget
						w.files += 2
					}
				} else {
					w.write(v, j.data)
					s.queued.Add(-int64(len(j.data)))
					v.pending.Add(-1)
				}
			}
			// Avoid a linear scan per SSE chunk; finish signals/tick/Close do the scan.
			if j.stream == nil {
				w.finish(false)
			}
		case <-tick.C:
			w.finish(false)
		case <-cleanup.C:
			w.recount()
		}
	}
}
func (w *worker) write(v *Stream, p []byte) {
	d := w.live[v]
	if d == nil || !d.reserved || d.halted {
		return
	}
	if int64(len(p)) > w.s.opts.MaxBytes-w.used {
		d.halted = true
		v.markLoss("quota")
		return
	}
	flags := os.O_WRONLY | os.O_APPEND
	if d.saved == 0 {
		flags |= os.O_CREATE | os.O_EXCL
	}
	f, err := w.s.root.OpenFile(v.id+".part", flags, 0600)
	if err != nil {
		d.halted = true
		v.markLoss("io")
		return
	}
	n, err := f.Write(p)
	closeErr := f.Close()
	d.saved += int64(n)
	w.used += int64(n)
	if err != nil || closeErr != nil || n != len(p) {
		d.halted = true
		v.markLoss("io")
	}
}
func (w *worker) finish(shutdown bool) {
	for v, d := range w.live {
		e := v.end.Load()
		if !shutdown && (e == nil || v.pending.Load() != 0) {
			continue
		}
		if e == nil || v.pending.Load() != 0 {
			v.markLoss("shutdown")
			e = &ending{terminal: "shutdown"}
		}
		if d.reserved {
			w.publish(v, d, e)
		}
		delete(w.live, v)
		w.s.active.Add(-1)
	}
}
func (w *worker) publish(v *Stream, d *diskStream, e *ending) {
	m := v.manifest
	m.ObservedBytes = v.observed.Load()
	m.SavedBytes = d.saved
	m.Terminal = e.terminal
	m.Status = e.status
	part := v.id + ".part"
	if d.saved > 0 {
		m.Body = part
		f, err := w.s.root.OpenFile(part, os.O_WRONLY, 0)
		if err != nil {
			v.markLoss("io")
		} else {
			if syncErr := f.Sync(); f.Close() != nil || syncErr != nil {
				v.markLoss("io")
			}
		}
	}
	if v.loss.Load() == nil && m.ObservedBytes != m.SavedBytes {
		v.markLoss("queue")
	}
	if loss := v.loss.Load(); loss != nil {
		m.Loss = *loss
	} else {
		m.Complete = true
	}
	raw, err := json.Marshal(m)
	if err != nil || len(raw)+1 > manifestBudget {
		v.markLoss("io")
		return
	}
	tmp := v.id + ".tmp"
	f, err := w.s.root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		v.markLoss("io")
		return
	}
	raw = append(raw, '\n')
	n, writeErr := f.Write(raw)
	syncErr := f.Sync()
	closeErr := f.Close()
	if n != len(raw) || writeErr != nil || syncErr != nil || closeErr != nil || w.s.root.Rename(tmp, v.id+".json") != nil {
		_ = w.s.root.Remove(tmp)
		v.markLoss("io")
		return
	}
	w.used -= manifestBudget - int64(len(raw))
	if d.saved == 0 {
		w.files--
	}
}

func ownedFile(name string) bool {
	id, ext, ok := strings.Cut(name, ".")
	if !ok || (ext != "part" && ext != "tmp" && ext != "json") || !strings.HasPrefix(id, "ccxraw-") {
		return false
	}
	uid, seq, ok := strings.Cut(strings.TrimPrefix(id, "ccxraw-"), "-")
	if !ok || len(uid) != 32 {
		return false
	}
	if _, err := hex.DecodeString(uid); err != nil {
		return false
	}
	_, err := strconv.ParseUint(seq, 10, 64)
	return err == nil
}
func (w *worker) recount() {
	dir, err := w.s.root.Open(".")
	if err != nil {
		w.usable = false
		w.s.note("io")
		return
	}
	defer dir.Close()
	active := map[string]*diskStream{}
	var used int64
	var files int
	for v, d := range w.live {
		if d.reserved {
			active[v.id] = d
			used += d.saved + manifestBudget
			files += 2
		}
	}
	cutoff := time.Now().Add(-w.s.opts.Retention)
	for {
		entries, err := dir.ReadDir(128)
		for _, e := range entries {
			name := e.Name()
			if !ownedFile(name) || !e.Type().IsRegular() {
				continue
			}
			id, _, _ := strings.Cut(name, ".")
			if active[id] != nil {
				continue
			}
			f, statErr := e.Info()
			if errors.Is(statErr, os.ErrNotExist) {
				continue // The paired commit marker may have just been removed.
			}
			if statErr != nil {
				w.usable = false
				w.s.note("io")
				return
			}
			if f.ModTime().Before(cutoff) {
				// Remove the commit marker first; an expired body must not leave a complete record.
				markerErr := w.s.root.Remove(id + ".json")
				if markerErr == nil || errors.Is(markerErr, os.ErrNotExist) {
					if removeErr := w.s.root.Remove(name); removeErr == nil || errors.Is(removeErr, os.ErrNotExist) {
						continue
					}
				}
			}
			files++
			used += f.Size()
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			w.usable = false
			w.s.note("io")
			return
		}
	}
	w.used, w.files, w.usable = used, files, true
}

// These context values are attached exclusively by authenticated proxy handling.
type sessionKey struct{}
type attemptKey struct{}

func WithSession(ctx context.Context, s *Session) context.Context {
	if s == nil {
		return ctx
	}
	return context.WithValue(ctx, sessionKey{}, s)
}
func FromContext(ctx context.Context) *Session { s, _ := ctx.Value(sessionKey{}).(*Session); return s }
func WithAttempt(ctx context.Context, id string) context.Context {
	if FromContext(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, attemptKey{}, id)
}
func Attempt(ctx context.Context) string { id, _ := ctx.Value(attemptKey{}).(string); return id }
