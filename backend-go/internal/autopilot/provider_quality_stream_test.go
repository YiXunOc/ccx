package autopilot

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
)

const qualityResponsesText = `data: {"type":"response.output_text.delta","delta":"{\"answer\":323,\"sequence\":13,\"checksum\":\"ABC\"}"}` + "\n\n"
const qualityResponsesDone = `data: {"type":"response.completed","response":{"status":"completed"}}` + "\n\n"

func TestProviderQualityProbeWaitsForVisibleText(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		var body struct{ Stream bool }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !body.Stream || r.Header.Get("Accept") != "text/event-stream" {
			t.Errorf("expected a streaming probe, body=%+v, err=%v", body, err)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, ": ping\n\ndata: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"thinking\"}\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(65 * time.Millisecond)
		_, _ = fmt.Fprint(w, qualityResponsesText)
		w.(http.Flusher).Flush()
		time.Sleep(90 * time.Millisecond)
		_, _ = fmt.Fprint(w, qualityResponsesDone)
	}))
	defer server.Close()
	start := time.Now()
	sample := runQualityFixtureSample(t, server.URL, "responses", time.Second)
	elapsed := time.Since(start).Milliseconds()
	if sample.ErrorCode != "" || sample.Score != 1 || hits.Load() != 1 {
		t.Fatalf("sample=%+v hits=%d", sample, hits.Load())
	}
	// Decode the external field: it must distinguish a real value from null.
	timing := qualityJSONTiming(t, sample)
	if timing.FirstContentMs == nil || *timing.FirstContentMs-sample.LatencyMs < 45 || elapsed-*timing.FirstContentMs < 60 {
		t.Fatalf("header=%d first=%v elapsed=%d", sample.LatencyMs, timing, elapsed)
	}
}

func TestProviderQualityProbeStreamingProtocols(t *testing.T) {
	const answer = `{\"answer\":323,\"sequence\":13,\"checksum\":\"ABC\"}`
	for _, tc := range []struct{ service, path, stream string }{
		{"chat", "/v1/chat/completions", `{"choices":[{"delta":{"role":"assistant","reasoning_content":"ignore"}}]}` + "\n\ndata: " + `{"choices":[{"delta":{"content":"` + answer + `"},"finish_reason":"stop"}]}`},
		{"messages", "/v1/messages", `{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"ignore"}}` + "\n\ndata: " + `{"type":"content_block_start","index":1,"content_block":{"type":"text","text":"{"}}` + "\n\ndata: " + `{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"` + answer[1:] + `"}}` + "\n\ndata: " + `{"type":"message_delta","delta":{"stop_reason":"end_turn"}}` + "\n\ndata: " + `{"type":"message_stop"}`},
		{"gemini", "/v1beta/models/test-model:streamGenerateContent", `{"candidates":[{"content":{"parts":[{"text":"ignore","thought":true},{"text":"` + answer + `"}]},"finishReason":"STOP"}]}`},
	} {
		t.Run(tc.service, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || r.URL.Path != tc.path {
					t.Errorf("path=%s err=%v", r.URL.Path, err)
				}
				if tc.service == "gemini" {
					if r.URL.Query().Get("alt") != "sse" || body["stream"] != nil || body["model"] != nil {
						t.Errorf("bad Gemini stream request: %s %+v", r.URL, body)
					}
				} else if body["stream"] != true {
					t.Errorf("missing stream=true: %+v", body)
				}
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				_, _ = fmt.Fprint(w, "data: "+tc.stream+"\n\n")
			}))
			defer server.Close()
			sample := runQualityFixtureSample(t, server.URL, tc.service, time.Second)
			if sample.ErrorCode != "" || sample.Score != 1 || sample.FirstContentMs == nil {
				t.Fatalf("sample=%+v", sample)
			}
		})
	}
}

func TestProviderQualityProbeRejectsUnqualifiedStreams(t *testing.T) {
	for _, tc := range []struct {
		name, mime, wire, code string
		first                  bool
	}{
		{"ignored_stream", "application/json", `{"output_text":"not a stream"}`, "stream_unsupported", false},
		{"no_body", "text/event-stream", ": ping\n\n" + qualityResponsesDone, "no_first_content", false},
		{"snapshot_only", "text/event-stream", `data: {"type":"response.completed","response":{"output":[{"type":"message","content":[{"type":"output_text","text":"answer"}]}]}}` + "\n\n", "no_first_content", false},
		{"eof_after_text", "text/event-stream", qualityResponsesText, "stream_incomplete", true},
		{"upstream_error", "text/event-stream", qualityResponsesText + "event: error\ndata: {}\n\n", "upstream_stream_failed", true},
		{"incomplete", "text/event-stream", qualityResponsesText + "event: response.incomplete\ndata: {}\n\n", "stream_incomplete", true},
		{"oversize", "text/event-stream", qualityResponsesText + ": " + strings.Repeat("x", 64*1024) + "\n\n", "response_too_large", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", tc.mime)
				_, _ = fmt.Fprint(w, tc.wire)
			}))
			defer server.Close()
			sample := runQualityFixtureSample(t, server.URL, "responses", time.Second)
			if sample.ErrorCode != tc.code || sample.Score != 0 || (qualityJSONTiming(t, sample).FirstContentMs != nil) != tc.first {
				t.Fatalf("sample=%+v, want %s first=%v", sample, tc.code, tc.first)
			}
		})
	}
}

func TestProviderQualityProbeTimesOutWhileReadingStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, ": ping\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	sample := runQualityFixtureSample(t, server.URL, "responses", 150*time.Millisecond)
	if sample.ErrorCode != "request_timeout" || qualityJSONTiming(t, sample).FirstContentMs != nil {
		t.Fatalf("sample=%+v", sample)
	}
}

func TestProviderQualityVersionIsolation(t *testing.T) {
	for _, tt := range []struct {
		source, version string
		usable          bool
	}{
		{"probe", "pq-v1-20260715", false}, {"probe", "", false}, {"probe", "future", false},
		{"probe", "pq-v2-first-content", true}, {"user_feedback", "", true},
	} {
		t.Run(tt.source+"/"+tt.version, func(t *testing.T) {
			profile := ModelProfile{ModelID: "test-model", MetricsKey: "endpoint", ProviderQualitySource: tt.source, ProviderQualityProbeVersion: tt.version, ProviderQualityScore: .25, ProviderQualityConfidence: 1, ProbeSuccess: true}
			_, manual := ManualOrderQuality([]ModelProfile{profile}, profile.ModelID, profile.MetricsKey)
			entry := channelScoreEntry{DomainProfiles: []ModelProfile{profile}}
			applyDomainStrength(&entry, "")
			if manual != tt.usable || (measuredProviderQualityScore(profile) != .5) != tt.usable || (providerQualityFactor(&profile) != 1) != tt.usable || (entry.ScoringCandidate.ProviderQualityConfidence > 0) != tt.usable {
				t.Fatalf("version %q: manual=%v measured=%v factor=%v channelConfidence=%v", tt.version, manual, measuredProviderQualityScore(profile), providerQualityFactor(&profile), entry.ScoringCandidate.ProviderQualityConfidence)
			}
		})
	}
}

func TestProviderQualityProbeUsesResponsesTerminalSnapshot(t *testing.T) {
	const prefix = `data: {"type":"response.output_text.delta","delta":"{"}` + "\n\n"
	const final = `data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"reasoning","summary":[{"text":"ignore"}]},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"{\"answer\":323,\"sequence\":13,\"checksum\":\"ABC\"}"}]}]}}` + "\n\n"
	for _, tc := range []struct{ name, wire, code string }{
		{"complete_prefix", prefix + final, ""},
		{"no_duplication", qualityResponsesText + final, ""},
		{"conflicting_snapshot", strings.Replace(prefix, `"{"`, `"wrong"`, 1) + final, "stream_snapshot_mismatch"},
		{"snapshot_only", final, "no_first_content"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = fmt.Fprint(w, tc.wire)
			}))
			defer server.Close()
			got := runQualityFixtureSample(t, server.URL, "responses", time.Second)
			if got.ErrorCode != tc.code || (tc.code == "" && (got.Score != 1 || got.FirstContentMs == nil)) || (tc.name == "snapshot_only" && got.FirstContentMs != nil) {
				t.Fatalf("sample=%+v, want code %q", got, tc.code)
			}
		})
	}
}

func TestProviderQualityProbeResponsesBlockPersistence(t *testing.T) {
	const answer = `{"answer":323,"sequence":13,"checksum":"ABC"}`
	const left = `{"answer":323,"sequence":`
	const right = `13,"checksum":"ABC"}`
	event := func(v map[string]any) string {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return "data: " + string(data) + "\n\n"
	}
	fragment := func(kind string, output, content int, text string) string {
		field := "delta"
		if kind == "done" {
			field = "text"
		}
		return event(map[string]any{"type": "response.output_text." + kind, "output_index": output, "content_index": content, field: text})
	}
	message := func(texts ...string) map[string]any {
		parts := make([]any, 0, len(texts))
		for _, text := range texts {
			parts = append(parts, map[string]any{"type": "output_text", "text": text})
		}
		return map[string]any{"type": "message", "role": "assistant", "content": parts}
	}
	completed := func(items ...map[string]any) string {
		if items == nil {
			items = []map[string]any{}
		}
		return event(map[string]any{"type": "response.completed", "response": map[string]any{"status": "completed", "output": items}})
	}
	for _, tc := range []struct {
		name, wire, code string
		first            bool
	}{
		{"done fills delta", fragment("delta", 0, 0, "{") + fragment("done", 0, 0, answer) + qualityResponsesDone, "", true},
		{"done never timestamps", fragment("done", 0, 0, answer) + qualityResponsesDone, "no_first_content", false},
		{"done conflicts", fragment("delta", 0, 0, "wrong") + fragment("done", 0, 0, answer) + qualityResponsesDone, "stream_snapshot_mismatch", true},
		{"content blocks", fragment("delta", 0, 0, "{") + fragment("delta", 0, 1, right) + completed(message(left, right)), "", true},
		{"out of order outputs", fragment("delta", 1, 0, right) + fragment("delta", 0, 0, "{") + completed(message(left), message(right)), "", true},
		{"done and completed do not duplicate", fragment("delta", 0, 0, "{") + fragment("done", 0, 0, answer) + completed(message(answer)), "", true},
		{"completed cannot rewrite done", fragment("delta", 0, 0, "{") + fragment("done", 0, 0, answer) + completed(message(answer+"extra")), "stream_snapshot_mismatch", true},
		{"missing output uses deltas", fragment("delta", 0, 0, answer) + qualityResponsesDone, "", true},
		{"empty output conflicts", fragment("delta", 0, 0, answer) + completed(), "stream_snapshot_mismatch", true},
		{"empty block conflicts", fragment("delta", 0, 0, answer) + completed(message("")), "stream_snapshot_mismatch", true},
		{"missing block conflicts", fragment("delta", 0, 1, answer) + completed(message(answer)), "stream_snapshot_mismatch", true},
		{"snapshot only", completed(message(answer)), "no_first_content", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, tc.wire)
			}))
			defer server.Close()
			const key = "test-key"
			probe, store, ep := newProviderQualityProbeFixture(t, server.URL, key, 1)
			ep.ServiceType = "responses"
			if err := probe.profiles.Upsert(ep); err != nil {
				t.Fatal(err)
			}
			old := &ModelProfile{ChannelUID: ep.ChannelUID, ChannelKind: ep.ChannelKind, ModelID: "test-model", MetricsKey: computeMetricsIdentityKey(server.URL, key, "responses"), ProviderQualityScore: .625, ProviderQualityConfidence: .8, ProviderQualitySource: "probe", ProviderQualityProbeVersion: "pq-v1-20260715"}
			if err := store.Upsert(old); err != nil {
				t.Fatal(err)
			}
			if err := store.Flush(); err != nil {
				t.Fatal(err)
			}
			got, err := probe.Probe(context.Background(), ProviderQualityProbeRequest{EndpointUID: ep.EndpointUID, ModelID: old.ModelID})
			if err != nil {
				t.Fatal(err)
			}
			reload, err := NewModelProfileStoreWithDB(store.db)
			if err != nil {
				t.Fatal(err)
			}
			row := reload.Get(ep.ChannelUID, ep.ChannelKind, old.MetricsKey, old.ModelID)
			if row == nil {
				t.Fatal("missing profile after reload")
			}
			want := 1.0
			stored, version := want, providerQualityCanaryVersion
			if tc.code != "" {
				want, stored, version = 0, .625, "pq-v1-20260715"
			}
			s := got.Samples[0]
			if s.ErrorCode != tc.code || s.Score != want || (s.FirstContentMs != nil) != tc.first || got.Persisted != (tc.code == "") || row.ProviderQualityScore != stored || row.ProviderQualityProbeVersion != version {
				t.Fatalf("sample=%+v persisted=%v stored=%.3f version=%q (want %q %.3f %.3f %q)", s, got.Persisted, row.ProviderQualityScore, row.ProviderQualityProbeVersion, tc.code, want, stored, version)
			}
		})
	}
}

func TestProviderQualitySSELineEndings(t *testing.T) {
	const want = `{"answer":323,"sequence":13,"checksum":"ABC"}`
	normal := qualityResponsesText + qualityResponsesDone
	for _, tc := range []struct{ name, wire, code string }{
		{"LF", normal, ""},
		{"CRLF", strings.ReplaceAll(normal, "\n", "\r\n"), ""},
		{"CR", strings.ReplaceAll(normal, "\n", "\r"), ""},
		{"BOM", "\ufeff" + normal, ""},
		{"CR and BOM", "\ufeff" + strings.ReplaceAll(normal, "\n", "\r"), ""},
		{"non-initial BOM is not stripped", ": ping\n\n\ufeff" + normal, "no_first_content"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text, first, code := readProviderQualityStream(strings.NewReader(tc.wire), int64(len(tc.wire)), "responses", time.Now())
			if code != tc.code || (tc.code == "" && (text != want || first == nil)) || (tc.code != "" && first != nil) {
				t.Fatalf("text=%q first=%v code=%q", text, first, code)
			}
			_, _, code = readProviderQualityStream(strings.NewReader(tc.wire), int64(len(tc.wire)-2), "responses", time.Now())
			if code != "response_too_large" {
				t.Fatalf("raw byte cap: %s", code)
			}
		})
	}
}

func TestProviderQualityProbeDispatchesCREventWithoutNextByte(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		// Send the CRLF across flushes, then a standalone CR frame boundary.
		// No subsequent byte arrives before the probe deadline.
		firstLine := strings.TrimSuffix(qualityResponsesText, "\n\n")
		_, _ = io.WriteString(w, firstLine+"\r")
		flusher.Flush()
		_, _ = io.WriteString(w, "\n\r")
		flusher.Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	got := runQualityFixtureSample(t, server.URL, "responses", 150*time.Millisecond)
	if got.ErrorCode != "request_timeout" || got.FirstContentMs == nil || got.Score != 0 {
		t.Fatalf("first CR-delimited event must be observed before timeout: %+v", got)
	}
}

func TestProviderQualityProbeDoesNotReplayPost(t *testing.T) {
	for _, tc := range []struct {
		name                string
		status              int
		proxy, preferDirect bool
	}{
		{"direct_403_no_proxy_replay", 403, true, true}, {"direct_451_no_proxy_replay", 451, true, true},
		{"redirect_307", 307, false, false}, {"redirect_308", 308, false, false},
		{"configured_proxy_without_direct_preference", 403, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var first, second atomic.Int32
			other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				second.Add(1)
				w.WriteHeader(http.StatusForbidden)
			}))
			defer other.Close()
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				first.Add(1)
				w.Header().Set("Location", other.URL)
				w.WriteHeader(tc.status)
			}))
			defer origin.Close()
			cfg := &config.UpstreamConfig{ProxyPreferDirect: tc.preferDirect}
			if tc.proxy {
				cfg.ProxyURL = other.URL
			}
			probe := &ProviderQualityProbe{config: ProviderQualityProbeConfig{RequestTimeout: time.Second}.withDefaults()}
			got := probe.runSample(context.Background(), &KeyEndpointProfile{ServiceType: "responses", BaseURL: origin.URL}, cfg, "test-key", "test-model", 1)
			wantOrigin, wantOther := int32(1), int32(0)
			if tc.proxy && !tc.preferDirect {
				wantOrigin, wantOther = 0, 1
			}
			if first.Load() != wantOrigin || second.Load() != wantOther || got.ErrorCode != fmt.Sprintf("upstream_http_%d", tc.status) {
				t.Fatalf("origin=%d other=%d sample=%+v", first.Load(), second.Load(), got)
			}
		})
	}
}

func runQualityFixtureSample(t *testing.T, endpointURL, service string, timeout time.Duration) ProviderQualitySampleResult {
	t.Helper()
	p := &ProviderQualityProbe{config: ProviderQualityProbeConfig{RequestTimeout: timeout}.withDefaults()}
	return p.runSample(context.Background(), &KeyEndpointProfile{BaseURL: endpointURL, ServiceType: service}, &config.UpstreamConfig{}, "test-key", "test-model", 1)
}

func qualityJSONTiming(t *testing.T, sample ProviderQualitySampleResult) struct{ FirstContentMs *int64 } {
	t.Helper()
	var timing struct{ FirstContentMs *int64 }
	data, err := json.Marshal(sample)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &timing); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"firstContentMs":`) {
		t.Fatalf("firstContentMs missing: %s", data)
	}
	return timing
}
