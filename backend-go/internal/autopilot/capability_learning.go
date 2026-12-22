package autopilot

import (
	"sync"
	"sync/atomic"
	"time"
)

const capabilityLearningQueueSize = 256

// ReasoningCapabilityEvidence is a sanitized, protocol-derived capability observation.
// Callers must not submit ordinary success or absence of reasoning output as evidence.
type ReasoningCapabilityEvidence struct {
	ChannelUID  string
	ChannelKind string
	MetricsKey  string
	ModelID     string
	State       CapabilitySupport
	Source      string
	ObservedAt  time.Time
}

// CapabilityLearner applies explicit response evidence asynchronously. Enqueue never blocks.
type CapabilityLearner struct {
	store     *ModelProfileStore
	queue     chan ReasoningCapabilityEvidence
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	stopped   atomic.Bool
	dropped   atomic.Uint64
}

func NewCapabilityLearner(store *ModelProfileStore) *CapabilityLearner {
	if store == nil {
		return nil
	}
	l := &CapabilityLearner{
		store: store,
		queue: make(chan ReasoningCapabilityEvidence, capabilityLearningQueueSize),
		stop:  make(chan struct{}),
		done:  make(chan struct{}),
	}
	go l.run()
	return l
}

// Observe queues explicit support/unsupported evidence; unknown is intentionally ignored.
func (l *CapabilityLearner) Observe(e ReasoningCapabilityEvidence) bool {
	if l == nil || l.stopped.Load() || e.State == CapabilitySupportUnknown || e.ChannelUID == "" || e.ChannelKind == "" || e.MetricsKey == "" || e.ModelID == "" {
		return false
	}
	select {
	case l.queue <- e:
		return true
	default:
		l.dropped.Add(1)
		return false
	}
}

func (l *CapabilityLearner) Dropped() uint64 {
	if l == nil {
		return 0
	}
	return l.dropped.Load()
}

func (l *CapabilityLearner) Close() {
	if l == nil {
		return
	}
	l.closeOnce.Do(func() {
		l.stopped.Store(true)
		close(l.stop)
	})
	<-l.done
}

func (l *CapabilityLearner) run() {
	defer close(l.done)
	batch := make([]ReasoningCapabilityEvidence, 0, 32)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	flush := func() {
		merged := make(map[string]ReasoningCapabilityEvidence)
		for _, evidence := range batch {
			key := evidence.ChannelUID + "|" + evidence.ChannelKind + "|" + evidence.MetricsKey + "|" + evidence.ModelID
			if current, ok := merged[key]; ok {
				if current.State == CapabilitySupportUnsupported || evidence.State == CapabilitySupportUnsupported {
					evidence.State = CapabilitySupportUnsupported
				}
			}
			merged[key] = evidence
		}
		for _, evidence := range merged {
			profile := l.store.Get(evidence.ChannelUID, evidence.ChannelKind, evidence.MetricsKey, evidence.ModelID)
			if profile == nil {
				continue
			}
			profile.ReasoningSupport = mergeCapabilitySupport(profile.ReasoningSupport, evidence.State)
			profile.SupportsReasoning = profile.ReasoningSupport == CapabilitySupportSupported
			profile.UpdatedAt = evidence.ObservedAt
			if profile.UpdatedAt.IsZero() {
				profile.UpdatedAt = time.Now().UTC()
			}
			_ = l.store.Upsert(profile)
		}
		if len(merged) > 0 && l.store.DB() != nil {
			_ = l.store.Flush()
		}
		batch = batch[:0]
	}
	for {
		select {
		case evidence := <-l.queue:
			batch = append(batch, evidence)
			if len(batch) >= cap(batch) {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-l.stop:
			for {
				select {
				case evidence := <-l.queue:
					batch = append(batch, evidence)
				default:
					flush()
					return
				}
			}
		}
	}
}
