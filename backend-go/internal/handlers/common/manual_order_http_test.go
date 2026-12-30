package common_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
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

func TestManualOrderResponsesOutbound(t *testing.T) {
	for _, test := range []struct {
		name, mode, want string
		enabled          bool
		rejectCheap      bool
		rejectBoth       bool
		measured         bool
	}{
		{"cost", "cost_first", "cheap:alpha", true, false, false, false},
		{"quality", "quality_first", "expensive:delta", true, false, false, false},
		{"balanced", "balanced", "cheap:alpha", true, false, false, false},
		{"balanced_measured", "balanced", "first-url:beta", true, false, false, true},
		{"retry", "cost_first", "first-url:beta", true, true, false, false},
		{"failover", "cost_first", "expensive:gamma", true, true, true, false},
		{"global_relative_price_retry", "cost_first", "expensive:gamma", true, true, false, false},
		{"global_relative_price_return", "cost_first", "first-url:beta", true, true, false, false},
		{"global_relative_price_unpriced", "cost_first", "first-url:beta", true, true, false, false},
		{"global_relative_price_balanced", "balanced", "expensive:gamma", true, false, false, false},
		{"global_relative_price_quality", "quality_first", "first-url:beta", true, false, false, false},
		{"global_relative_price_path1", "cost_first", "first-url:beta", true, false, false, false},
		{"global_relative_price_path3", "cost_first", "first-url:beta", false, false, false, false},
		{"legacy", "cost_first", "first-url:beta", false, false, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			attempts := make(chan string, 12)
			endpoint := func(name string) *httptest.Server {
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "text/event-stream")
					label := name + ":" + strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
					attempts <- label
					if (test.rejectCheap && name == "cheap") || (test.rejectBoth && name == "first-url") || ((test.name == "global_relative_price_return" || test.name == "global_relative_price_unpriced") && name == "expensive") {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(502)
						fmt.Fprint(w, `{"error":{"message":"temporary upstream failure"}}`)
						return
					}
					fmt.Fprintf(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":%q}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n", label)
				}))
				t.Cleanup(s.Close)
				return s
			}
			a, b, c := endpoint("cheap"), endpoint("first-url"), endpoint("expensive")
			on := test.enabled
			cfg := config.Config{AutopilotRouting: config.AutopilotRoutingConfig{ManualOrderEnabled: &on}, ResponsesUpstream: []config.UpstreamConfig{
				{Name: "cheap", ChannelUID: "ch_cheap", ServiceType: "responses", Priority: 1, BaseURL: b.URL, BaseURLs: []string{b.URL, a.URL}, APIKeys: []string{"alpha", "beta"}, APIKeyConfigs: []config.APIKeyConfig{{Key: "alpha", BaseURL: a.URL, Weight: 1}, {Key: "beta", BaseURL: b.URL, Weight: 100}}},
				{Name: "expensive", ChannelUID: "ch_expensive", ServiceType: "responses", Priority: 2, BaseURL: c.URL, APIKeys: []string{"gamma", "delta"}},
			}}
			if strings.HasPrefix(test.name, "global_relative_price_") {
				low, middle, high := 10.0, 12.0, 20.0
				cfg.ResponsesUpstream[0].APIKeyConfigs[0].RelativePrice = &low
				cfg.ResponsesUpstream[0].APIKeyConfigs[1].RelativePrice = &high
				cfg.ResponsesUpstream[1].APIKeyConfigs = []config.APIKeyConfig{{Key: "gamma", RelativePrice: &middle}}
				if test.name == "global_relative_price_unpriced" {
					cfg.ResponsesUpstream[0].APIKeyConfigs[1].RelativePrice = nil
				}
				if strings.HasSuffix(test.name, "path1") || strings.HasSuffix(test.name, "path3") {
					tooLow := 0.0
					cfg.ResponsesUpstream[1].APIKeyConfigs[0].RelativePrice = &tooLow
				}
				if strings.HasSuffix(test.name, "path1") {
					cfg.AutopilotRouting.KillSwitch = true
				}
			}
			if test.measured {
				cfg.ResponsesUpstream[0].APIKeys = append(cfg.ResponsesUpstream[0].APIKeys, "epsilon")
				cfg.ResponsesUpstream[0].APIKeyConfigs = append(cfg.ResponsesUpstream[0].APIKeyConfigs, config.APIKeyConfig{Key: "epsilon", BaseURL: a.URL})
			}
			env := newAffinityTestEnv(t, cfg)
			defer env.cleanup()
			cm := env.scheduler.GetConfigManager()
			if err := cm.SetResponsesChannelStatus(1, "active"); err != nil {
				t.Fatal(err)
			}
			router := autopilot.NewSmartRouter(nil, nil, nil, cm)
			if test.name == "global_relative_price_balanced" || test.name == "global_relative_price_quality" {
				store, err := autopilot.NewModelProfileStore(filepath.Join(t.TempDir(), "prices-models.db"))
				if err != nil {
					t.Fatal(err)
				}
				defer store.Close()
				for _, v := range []struct {
					uid, url, key string
					quality       float64
				}{{"ch_cheap", a.URL, "alpha", .45}, {"ch_cheap", b.URL, "beta", .97}, {"ch_expensive", c.URL, "gamma", .70}} {
					err = store.Upsert(&autopilot.ModelProfile{ChannelUID: v.uid, ChannelKind: "responses", ModelID: "sample-any-model", MetricsKey: metrics.GenerateMetricsIdentityKey(v.url, v.key, "responses"), ProviderQualityScore: v.quality, ProviderQualitySource: "probe", ProviderQualityProbeVersion: "pq-v2-first-content", ProviderQualityConfidence: 1, LastProbeAt: time.Now()})
					if err != nil {
						t.Fatal(err)
					}
				}
				router.SetModelProfileStore(store)
			}
			if test.measured {
				store, err := autopilot.NewModelProfileStore(filepath.Join(t.TempDir(), "models.db"))
				if err != nil {
					t.Fatal(err)
				}
				defer store.Close()
				for _, v := range []struct {
					url, key string
					quality  float64
				}{{a.URL, "alpha", .1}, {b.URL, "beta", .9}, {a.URL, "epsilon", .8}} {
					if err := store.Upsert(&autopilot.ModelProfile{ChannelUID: "ch_cheap", ChannelKind: "responses", ModelID: "sample-any-model", MetricsKey: metrics.GenerateMetricsIdentityKey(v.url, v.key, "responses"), ProviderQualityScore: v.quality, ProviderQualitySource: "probe", ProviderQualityProbeVersion: "pq-v2-first-content", ProviderQualityConfidence: .9}); err != nil {
						t.Fatal(err)
					}
				}
				resolver := autopilot.NewModelResolver(store, cm)
				router.SetModelProfileStore(store)
				common.SetEndpointPolicyProviderHook(func(c *gin.Context, model string, _ *config.UpstreamConfig) *autopilot.EndpointAttemptPolicy {
					profile, _ := autopilot.RequestProfileFromContext(c.Request.Context())
					profile.Model = model
					return autopilot.BuildEndpointPolicy(autopilot.EndpointPolicyDeps{ModelResolver: resolver}, &profile, autopilot.RoutingModeAuto)
				})
				defer common.SetEndpointPolicyProviderHook(nil)
			}
			env.scheduler.SetCandidateFilterProvider(func(ctx context.Context, _ scheduler.ChannelKind, _ string) (scheduler.CandidateFilterFunc, scheduler.CandidateSelectionObserver) {
				profile, _ := autopilot.RequestProfileFromContext(ctx)
				return router.CandidateFilterForWithActual(&profile)
			})
			w := httptest.NewRecorder()
			g := newTestGinContext(w)
			g.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"sample-any-model","input":"hello","stream":true,"store":false,"max_output_tokens":16}`))
			g.Request.Header.Set("Content-Type", "application/json")
			g.Request.Header.Set("X-API-Key", "fixture-proxy")
			g.Request.Header.Set("X-Cost-Preference", test.mode)
			responses.Handler(&config.EnvConfig{ProxyAccessKey: "fixture-proxy", MaxRequestBodySize: 1 << 20}, cm, session.NewSessionManager(time.Hour, 10, 10000), env.scheduler)(g)
			if w.Code != 200 || !strings.Contains(w.Body.String(), test.want) {
				t.Fatalf("wanted %s, HTTP %d: %s", test.want, w.Code, w.Body.String())
			}
			want := []string{test.want}
			if test.name == "global_relative_price_return" || test.name == "global_relative_price_unpriced" {
				want = append([]string{"cheap:alpha", "expensive:gamma"}, want...)
			} else if test.rejectBoth {
				want = append([]string{"cheap:alpha", "first-url:beta"}, want...)
			} else if test.rejectCheap {
				want = append([]string{"cheap:alpha"}, want...)
			}
			if len(attempts) != len(want) {
				t.Fatalf("sent %d requests, want %v", len(attempts), want)
			}
			for _, v := range want {
				if got := <-attempts; got != v {
					t.Fatalf("outbound=%s, want %s", got, v)
				}
			}
		})
	}
}
