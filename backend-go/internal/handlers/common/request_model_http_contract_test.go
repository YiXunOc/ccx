package common_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/autopilot"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/handlers/common"
	"github.com/BenedictKing/ccx/internal/handlers/responses"
	"github.com/BenedictKing/ccx/internal/metrics"
	"github.com/BenedictKing/ccx/internal/scheduler"
	"github.com/BenedictKing/ccx/internal/session"
	"github.com/gin-gonic/gin"
)

func TestResponsesRequestModelHTTPContract(t *testing.T) {
	// Endpoint policy uses a process-wide hook; keep these cases serial.
	const (
		original = "gpt-6.2-sol"
		opus     = "claude-opus-5-5"
		mappedB  = "fixture-model-b"
		mappedC  = "fixture-model-c"
		chained  = "fixture-chained-model"
		kind     = scheduler.ChannelKindResponses
		path     = "/v1/responses"
		proxyKey = "fixture-proxy"
	)

	for _, tc := range []struct {
		name               string
		mappedTargets      []string // An empty target means no manual mapping on this physical channel.
		denyByKeyAllowlist bool
	}{
		{name: "single_wildcard_with_only_opus_profile", mappedTargets: []string{""}},
		{name: "failover_wildcard_with_only_opus_profiles", mappedTargets: []string{"", ""}},
		{name: "single_key_allowlist_denies_original", mappedTargets: []string{""}, denyByKeyAllowlist: true},
		{name: "single_manual_mapping_is_one_hop", mappedTargets: []string{mappedB}},
		{name: "failover_recomputes_manual_mapping_from_ingress", mappedTargets: []string{mappedB, mappedC}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			models, err := autopilot.NewModelProfileStore(filepath.Join(tmp, "models.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := models.Close(); err != nil {
					t.Error(err)
				}
			})
			endpoints, err := autopilot.NewProfileStore(filepath.Join(tmp, "endpoints.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := endpoints.Close(); err != nil {
					t.Error(err)
				}
			})

			type attempt struct {
				channel, method, path, authorization, model string
			}
			var mu sync.Mutex
			var wire, wantWire []attempt
			cfg := config.Config{AutopilotRouting: config.DefaultAutopilotRoutingConfig()}
			for i, mapped := range tc.mappedTargets {
				uid := fmt.Sprintf("ch_model_contract_%d", i)
				allowedKey := fmt.Sprintf("fixture-allowed-%d", i)
				status := http.StatusOK
				if i < len(tc.mappedTargets)-1 {
					status = http.StatusServiceUnavailable
				}
				up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var body struct {
						Model string `json:"model"`
					}
					decodeErr := json.NewDecoder(r.Body).Decode(&body)
					mu.Lock()
					wire = append(wire, attempt{uid, r.Method, r.URL.Path, r.Header.Get("Authorization"), body.Model})
					mu.Unlock()
					if decodeErr != nil {
						t.Errorf("decode upstream request: %v", decodeErr)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(status)
					if status == http.StatusServiceUnavailable {
						fmt.Fprint(w, `{"error":{"type":"server_error","message":"fixture overload"}}`)
						return
					}
					fmt.Fprintf(w, `{"id":%q,"object":"response","status":"completed","model":%q,"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`, "resp_"+uid, body.Model)
				}))
				t.Cleanup(up.Close)

				upstream := config.UpstreamConfig{
					Name: uid, ChannelUID: uid, BaseURL: up.URL, ServiceType: "responses",
					APIKeys: []string{allowedKey}, Priority: i + 1, Status: "active",
					AutoManaged: true, SupportedModels: []string{"*"},
				}
				wantModel := original
				var available []string
				modelID, family := opus, autopilot.ModelFamilyClaude
				if tc.denyByKeyAllowlist {
					upstream.APIKeyConfigs = []config.APIKeyConfig{{Key: allowedKey, AvailableModels: []string{opus}}}
				}
				if mapped != "" {
					wantModel = mapped
					upstream.ModelMapping = map[string]string{original: mapped, mapped: chained}
					wrongKey := "fixture-original-only-" + uid
					upstream.APIKeys = []string{wrongKey, allowedKey}
					upstream.APIKeyConfigs = []config.APIKeyConfig{
						{Key: wrongKey, AvailableModels: []string{original}},
						{Key: allowedKey, AvailableModels: []string{mapped}},
					}
					available = []string{mapped}
					modelID, family = mapped, autopilot.ModelFamilyUnknown
				}
				cfg.ResponsesUpstream = append(cfg.ResponsesUpstream, upstream)
				if !tc.denyByKeyAllowlist {
					wantWire = append(wantWire, attempt{uid, http.MethodPost, path, "Bearer " + allowedKey, wantModel})
				}

				// A model profile is evidence for that model, not an exhaustive endpoint inventory.
				keyHash := autopilot.KeyHashFromAPIKey(allowedKey)
				identity := metrics.GenerateMetricsIdentityKey(up.URL, allowedKey, "responses")
				if err := endpoints.Upsert(&autopilot.KeyEndpointProfile{
					EndpointUID: autopilot.GenerateEndpointUID(uid, up.URL, keyHash),
					ChannelUID:  uid, ChannelKind: string(kind), ServiceType: "responses",
					BaseURL: up.URL, IdentityBaseURL: up.URL, KeyHash: keyHash, MetricsKey: identity,
					HealthState: autopilot.HealthStateHealthy, AvailableModels: available,
				}); err != nil {
					t.Fatal(err)
				}
				if err := models.Upsert(&autopilot.ModelProfile{
					ChannelUID: uid, ChannelKind: string(kind), MetricsKey: identity,
					ModelID: modelID, ModelFamily: family, QualityTier: autopilot.QualityTierPremium,
					ContextTokens: 1_000_000, SupportsToolCalls: true, SupportsReasoning: true,
					SupportsVision: true, ProbeSuccess: true,
				}); err != nil {
					t.Fatal(err)
				}
			}

			env := newAffinityTestEnv(t, cfg)
			t.Cleanup(env.cleanup)
			t.Cleanup(env.scheduler.GetVectorsMetricsManager().Stop)
			cm := env.scheduler.GetConfigManager()
			resolver := autopilot.NewModelResolver(models, cm)
			smart := autopilot.NewSmartRouter(endpoints, nil, nil, cm)
			smart.SetModelResolver(resolver)
			smart.SetModelProfileStore(models)
			var ranked, endpointPolicyCalls atomic.Int32
			wantModelByChannel := make(map[string]string, len(wantWire))
			for _, attempt := range wantWire {
				wantModelByChannel[attempt.channel] = attempt.model
			}
			smart.SetOnCandidatesRanked(func(model, channelKind string, candidates []autopilot.RoutingCandidate) {
				ranked.Add(1)
				if model != original || channelKind != string(kind) {
					t.Errorf("SmartRouter ranked (%q, %q), want (%q, %q)", model, channelKind, original, kind)
				}
				for _, candidate := range candidates {
					if want := wantModelByChannel[candidate.ChannelUID]; candidate.ActualModel != want || want == "" {
						t.Errorf("SmartRouter candidate %s has model %q, want %q", candidate.ChannelUID, candidate.ActualModel, want)
					}
				}
			})
			env.scheduler.SetCandidateFilterProvider(func(ctx context.Context, _ scheduler.ChannelKind, _ string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
				profile, ok := autopilot.RequestProfileFromContext(ctx)
				if !ok {
					t.Error("Responses handler did not attach a request profile")
					return nil, nil
				}
				return smart.CandidateFilterFor(&profile), nil
			})
			common.SetEndpointPolicyProviderHook(func(c *gin.Context, model string, upstream *config.UpstreamConfig) *autopilot.EndpointAttemptPolicy {
				endpointPolicyCalls.Add(1)
				profile, ok := autopilot.RequestProfileFromContext(c.Request.Context())
				if !ok {
					t.Error("missing endpoint request profile")
					return nil
				}
				profile.Model = model
				return autopilot.BuildEndpointPolicy(autopilot.EndpointPolicyDeps{
					ProfileStore: endpoints, ModelResolver: resolver, GetRoutingCfg: cm.GetAutopilotRouting,
					APIKeyConfigs: config.NormalizeAPIKeyConfigsForView(*upstream),
				}, &profile, autopilot.RoutingModeAuto)
			})
			t.Cleanup(func() { common.SetEndpointPolicyProviderHook(nil) })

			mux := gin.New()
			mux.POST(path, responses.Handler(&config.EnvConfig{ProxyAccessKey: proxyKey, MaxRequestBodySize: 1 << 20}, cm,
				session.NewSessionManager(time.Hour, 10, 10000), env.scheduler))
			downstream := httptest.NewServer(mux)
			defer downstream.Close()
			req, err := http.NewRequest(http.MethodPost, downstream.URL+path, strings.NewReader(fmt.Sprintf(`{"model":%q,"input":"hello","stream":false,"store":false}`, original)))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-API-Key", proxyKey)
			client := downstream.Client()
			client.Timeout = 5 * time.Second
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}

			mu.Lock()
			gotWire := slices.Clone(wire)
			mu.Unlock()
			if !slices.Equal(gotWire, wantWire) {
				t.Errorf("upstream attempts = %+v, want %+v", gotWire, wantWire)
			}
			var result struct {
				ID    string `json:"id"`
				Error struct {
					Type string `json:"type"`
				} `json:"error"`
			}
			if err := json.Unmarshal(body, &result); err != nil {
				t.Fatalf("invalid downstream JSON, status=%d: %s", resp.StatusCode, body)
			}
			if tc.denyByKeyAllowlist {
				if resp.StatusCode != http.StatusServiceUnavailable || result.Error.Type != "service_unavailable" {
					t.Errorf("downstream = %d %s, want 503 service_unavailable", resp.StatusCode, body)
				}
			} else if winner := wantWire[len(wantWire)-1].channel; resp.StatusCode != http.StatusOK || result.ID != "resp_"+winner {
				t.Errorf("downstream = %d %s, want 200 from %s", resp.StatusCode, body, winner)
			}
			if len(tc.mappedTargets) > 1 && ranked.Load() < 2 {
				t.Errorf("SmartRouter rankings = %d, want at least two selection rounds", ranked.Load())
			}
			if got := int(endpointPolicyCalls.Load()); got != len(tc.mappedTargets) {
				t.Errorf("endpoint policy calls = %d, want %d", got, len(tc.mappedTargets))
			}

			wantOriginal, wantMapped, wantSource := "", tc.mappedTargets[len(tc.mappedTargets)-1], ""
			if wantMapped != "" {
				wantOriginal, wantSource = original, "manual_mapping"
			}
			for header, want := range map[string]string{
				"X-CCX-Original-Model": wantOriginal, "X-CCX-Mapped-Model": wantMapped, "X-CCX-Mapping-Source": wantSource,
			} {
				if got := resp.Header.Get(header); got != want {
					t.Errorf("downstream %s = %q, want %q", header, got, want)
				}
			}

			for i, sent := range wantWire {
				upstream := cfg.ResponsesUpstream[i]
				identity := metrics.GenerateMetricsIdentityKey(upstream.BaseURL, strings.TrimPrefix(sent.authorization, "Bearer "), upstream.ServiceType)
				logs := env.scheduler.GetChannelLogStore(kind).Get(identity)
				wantStatus, wantLogOriginal := http.StatusOK, ""
				if i < len(wantWire)-1 {
					wantStatus = http.StatusServiceUnavailable
				}
				if sent.model != original {
					wantLogOriginal = original
				}
				if len(logs) != 1 {
					t.Errorf("%s channel logs = %d, want one entry", sent.channel, len(logs))
					continue
				}
				if log := logs[0]; log.Model != sent.model || log.OriginalModel != wantLogOriginal || log.StatusCode != wantStatus {
					t.Errorf("%s channel log (model=%q original=%q status=%d), want (%q, %q, %d)", sent.channel, log.Model, log.OriginalModel, log.StatusCode, sent.model, wantLogOriginal, wantStatus)
				}
			}
		})
	}
}
