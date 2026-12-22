package autopilot

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestCapabilityLearnerIgnoresUnknownEvidence(t *testing.T) {
	store := &ModelProfileStore{cache: map[string]*ModelProfile{}, dirtyKeys: map[string]struct{}{}}
	learner := NewCapabilityLearner(store)
	defer learner.Close()
	if learner.Observe(ReasoningCapabilityEvidence{State: CapabilitySupportUnknown}) {
		t.Fatal("unknown evidence must not enter learning queue")
	}
}

func TestCapabilityLearnerAppliesEvidenceOnlyToExactProfile(t *testing.T) {
	known := ModelProfile{ChannelUID: "ch", ChannelKind: "responses", MetricsKey: "key-a", ModelID: "gpt-model", ReasoningSupport: CapabilitySupportUnknown}
	sibling := ModelProfile{ChannelUID: "ch", ChannelKind: "responses", MetricsKey: "key-b", ModelID: "gpt-model", ReasoningSupport: CapabilitySupportUnknown}
	store := &ModelProfileStore{cache: map[string]*ModelProfile{}, dirtyKeys: map[string]struct{}{}}
	store.cache[modelProfileKey(&known)] = &known
	store.cache[modelProfileKey(&sibling)] = &sibling
	learner := NewCapabilityLearner(store)
	defer learner.Close()
	if !learner.Observe(ReasoningCapabilityEvidence{ChannelUID: "ch", ChannelKind: "responses", MetricsKey: "key-a", ModelID: "gpt-model", State: CapabilitySupportSupported}) {
		t.Fatal("valid explicit evidence should enqueue")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if store.Get("ch", "responses", "key-a", "gpt-model").ReasoningSupport == CapabilitySupportSupported {
			if got := store.Get("ch", "responses", "key-b", "gpt-model").ReasoningSupport; got != CapabilitySupportUnknown {
				t.Fatalf("sibling key evidence leaked: %s", got)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("explicit evidence was not applied")
}

func TestCapabilityLearnerQueueIsBoundedAndNeverBlocks(t *testing.T) {
	learner := &CapabilityLearner{queue: make(chan ReasoningCapabilityEvidence, 1), dropped: atomic.Uint64{}}
	e := ReasoningCapabilityEvidence{ChannelUID: "c", ChannelKind: "responses", MetricsKey: "k", ModelID: "m", State: CapabilitySupportSupported}
	if !learner.Observe(e) {
		t.Fatal("first event should enqueue")
	}
	if learner.Observe(e) {
		t.Fatal("queue-full event must be dropped rather than block/enqueue")
	}
	if learner.Dropped() != 1 {
		t.Fatalf("dropped=%d, want 1", learner.Dropped())
	}
}
