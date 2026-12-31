package autopilot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

func TestRoutePreviewBuildsStreamingCanaryIdentity(t *testing.T) {
	body := []byte(`{"model":"fixture","input":"text","stream":true}`)
	p := buildRoutePreviewProfile(nil, scheduler.ChannelKindResponses, "fixture", "completion", body, config.ScenarioRoutingConfig{})
	if !p.Streaming || p.PromptHash == "" || !serveLatency(config.LatencyScoringConfig{Mode: "canary", CanaryPercent: 100}, &p) {
		t.Fatal("preview lost stream or bucket identity")
	}
}

func TestRoutingQualityEmptySnapshotAvoidsMaps(t *testing.T) {
	store := &ModelProfileStore{cache: make(map[string]*ModelProfile)}
	allocs := testing.AllocsPerRun(100, func() {
		r := routingQualityReader{profiles: store}
		if got := r.modelProfiles("ch", "responses", "m", ""); len(got) != 0 {
			panic("unexpected model")
		}
	})
	if allocs != 0 {
		t.Fatalf("empty snapshot allocated %v times", allocs)
	}
}

func BenchmarkRoutingQualityReview(b *testing.B) {
	original := log.Writer()
	log.SetOutput(io.Discard)
	defer log.SetOutput(original)
	for _, n := range []int{1, 32} {
		for _, mode := range []CostPreferenceMode{CostPrefBalanced} {
			name := string(mode)
			if name == "" {
				name = "ordinary"
			}
			b.Run(fmt.Sprintf("%d/%s", n, name), func(b *testing.B) {
				r := NewSmartRouter(nil, nil, nil, nil)
				r.modelProfileStore = &ModelProfileStore{cache: make(map[string]*ModelProfile)}
				p := &RequestProfile{Model: "quality-fixture", ChannelKind: "responses", Operation: "completion", TaskClass: TaskClassWorker, EstTokens: 100, Streaming: true}
				us := make([]config.UpstreamConfig, 2)
				ch := make([]scheduler.ChannelInfo, len(us))
				for i := range us {
					uid := fmt.Sprintf("route-%d", i)
					url := fmt.Sprintf("https://route-%d.invalid", i)
					us[i] = config.UpstreamConfig{ChannelUID: uid, BaseURL: url, ServiceType: "responses"}
					ch[i] = scheduler.ChannelInfo{Index: i, CollectGlobalKeys: true, Route: scheduler.ChannelRouteRef{ChannelUID: uid, Kind: "responses", Index: i}}
					for k := 0; k < n; k++ {
						key := fmt.Sprintf("fixture-%d-%d", i, k)
						price := float64(k + 1)
						us[i].APIKeys = append(us[i].APIKeys, key)
						us[i].APIKeyConfigs = append(us[i].APIKeyConfigs, config.APIKeyConfig{Key: key, RelativePrice: &price})
						for m := 0; m < 8 && n > 1; m++ {
							model := fmt.Sprintf("other-%d", m)
							if m == 0 {
								model = p.Model
							}
							v := &ModelProfile{ChannelUID: uid, ChannelKind: "responses", MetricsKey: computeMetricsIdentityKey(url, key, "responses"), ModelID: model, ProviderQualitySource: "user_feedback", ProviderQualityScore: .7, ProviderQualityConfidence: .7, LastProbeAt: time.Now()}
							r.modelProfileStore.cache[modelProfileKey(v)] = v
						}
					}
				}
				lookup := func(c scheduler.ChannelInfo) *config.UpstreamConfig { return &us[c.Index] }
				available := func(scheduler.ChannelInfo, *config.UpstreamConfig) bool { return true }
				weights := DefaultTaskWeights()[p.TaskClass]
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						got, err := r.executeFilter(ch, lookup, available, p, weights, nil, RoutingModeAuto, nil, nil, nil, nil, mode)
						if err != nil || len(got) != len(us) || mode != "" && len(got[0].GlobalKeyCandidates) != n {
							b.Errorf("incomplete routing decision: %d, %v", len(got), err)
							return
						}
					}
				})
			})
		}
	}
}

// Both priced Keys in the primary channel retain distinct execution identities.
// The second channel stays eligible but too expensive to win.
func TestRoutePreviewGlobalKeyWinnerSurvivesSQLite(t *testing.T) {
	body := []byte(`{"model":"sample-any-model","input":"hello world","stream":true,"max_output_tokens":16}`)
	profile := buildRoutePreviewProfile(nil, scheduler.ChannelKindResponses, "sample-any-model", "completion", body, config.ScenarioRoutingConfig{})
	on := true
	low, mid, high := .05, .10, 1.10
	const url = "https://primary.invalid"
	for _, mode := range []string{"shadow", "active", "canary"} {
		t.Run(mode, func(t *testing.T) {
			cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{ManualOrderEnabled: &on, GlobalKeyLatencyScoring: config.LatencyScoringConfig{Mode: mode, CanaryPercent: 100}}, ResponsesUpstream: []config.UpstreamConfig{
				{Name: "primary", ChannelUID: "preview-primary", BaseURL: url, ServiceType: "responses", Status: "active", Priority: 1, APIKeys: []string{"fixture-cheap", "fixture-fast"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "fixture-cheap", RelativePrice: &low}, {Key: "fixture-fast", RelativePrice: &mid}}},
				{Name: "backup", ChannelUID: "preview-backup", BaseURL: "https://backup.invalid", ServiceType: "responses", Status: "active", Priority: 2, APIKeys: []string{"fixture-backup"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "fixture-backup", RelativePrice: &high}}},
			}}
			sch, cm, cleanup := createTestScheduler(t, cfg)
			defer cleanup()
			if err := cm.SetResponsesChannelStatus(1, "active"); err != nil {
				t.Fatal(err)
			}
			router := NewSmartRouter(nil, nil, nil, cm)
			sch.SetCandidateFilterProvider(func(ctx context.Context, _ scheduler.ChannelKind, _ string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
				p, _ := RequestProfileFromContext(ctx)
				return router.CandidateFilterForWithActual(&p)
			})
			now := time.Now()
			keys := []string{"fixture-cheap", "fixture-fast"}
			for i, key := range keys {
				kh := KeyHashFromAPIKey(key)
				id, co, ok := StreamingLatencyIdentity(&profile, "preview-primary", "responses", GenerateEndpointUID("preview-primary", url, kh), kh, profile.Model, "")
				if !ok {
					t.Fatal("fixture identity")
				}
				ms := int64(40100)
				if i == 1 {
					ms = 10000
				}
				for j := 0; j < 8; j++ {
					router.ObserveLatency(id, co, LatencyObservation{At: now, FirstContentMs: ms, FirstVisibleTextMs: ms, Outcome: LatencyOutcomeSuccess})
				}
			}
			payload, _ := json.Marshal(RoutePreviewRequest{ChannelKind: "responses", Body: body})
			req := httptest.NewRequest(http.MethodPost, "/autopilot/route-preview", bytes.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Cost-Preference", "balanced")
			req.Header.Set("Session_id", "fixture-canary-session")
			w := httptest.NewRecorder()
			setupRoutePreviewTestRouter(t, router, sch).ServeHTTP(w, req)
			var out RoutePreviewResponse
			if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.SchedulerDiagnose == nil || out.SchedulerDiagnose.Trace == nil {
				t.Fatalf("preview HTTP %d: %s", w.Code, w.Body.String())
			}
			if strings.Contains(w.Body.String(), "fixture-canary-session") {
				t.Fatal("preview serialized the raw session")
			}
			tr := out.SchedulerDiagnose.Trace
			v := tr.GlobalKeyLatency
			if v == nil || !v.WinnerChanged || v.Applied != (mode != "shadow") {
				t.Fatalf("preview mismatch: %+v", v)
			}
			if mode == "canary" && out.SchedulerDiagnose.GlobalKeyCanaryBucket != "preview_hit" {
				t.Fatal("missing canary hit")
			}
			var first *scheduler.GlobalKeyScore
			for _, order := range tr.Orders {
				if order.Name == "manual_order_global_key" && len(order.Candidates) > 0 {
					first = order.Candidates[0].GlobalKey
				}
			}
			want := keys[1]
			if mode == "shadow" {
				want = keys[0]
			}
			if first == nil || first.KeyHash != KeyHashFromAPIKey(want) {
				t.Fatalf("preview top=%+v want=%s", first, want)
			}
			// Require the actual scheduler summary (not a manually constructed trace)
			// to survive a distinct SQLite reader, including a within-channel change.
			store, path := newTempTraceStore(t)
			uid := GenerateTraceUIDv2()
			store.Record(&RoutingDecisionTrace{TraceUID: uid, SchemaVersion: 2, Source: "proxy", RequestKind: "responses", TaskClass: TaskClassWorker, Mode: RoutingModeAuto, ManualIntentUID: "persist-fixture", CreatedAt: time.Now().UTC()})
			store.AttachSchedulerDecision(uid, NormalizeSelectionTrace(tr))
			detail, err := reopenTraceStore(t, path).GetTraceDetail(uid)
			if err != nil || detail == nil || detail.SchedulerDecision == nil {
				t.Fatalf("SQLite: %v", err)
			}
			saved := detail.SchedulerDecision.GlobalKeyLatency
			if saved == nil || saved.BaselineUID != saved.WithVisibleUID {
				t.Fatalf("not an intra-channel switch: %+v", saved)
			}
			bytes, err := json.Marshal(saved)
			if err != nil {
				t.Fatal(err)
			}
			for _, expected := range []string{`"baselineWinner"`, `"withVisibleWinner"`, `"protocol":"responses"`, GenerateEndpointUID("preview-primary", url, KeyHashFromAPIKey(keys[0])), GenerateEndpointUID("preview-primary", url, KeyHashFromAPIKey(keys[1])), KeyHashFromAPIKey(keys[0]), KeyHashFromAPIKey(keys[1])} {
				if !strings.Contains(string(bytes), expected) {
					t.Errorf("missing %s in SQLite summary: %s", expected, bytes)
				}
			}
			if strings.Contains(string(bytes), url) || strings.Contains(string(bytes), keys[0]) || strings.Contains(string(bytes), keys[1]) {
				t.Fatal("raw URL or Key leaked")
			}
		})
	}
}
