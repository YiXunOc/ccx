package scheduler

import (
	"context"
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/metrics"
	"testing"
)

func TestDerivedCandidateFilterUsesAdmittedSource(t *testing.T) {
	s, cleanup := createTestScheduler(t, config.Config{ResponsesUpstream: []config.UpstreamConfig{{
		Name: "derived", ChannelUID: "derived", BaseURL: "https://derived.invalid", APIKeys: []string{"fixture"},
		ServiceType: "responses", Status: "active", SupportedModels: []string{"D"}, ModelMapping: map[string]string{"D": "E"},
	}}})
	defer cleanup()
	var observed string
	s.SetCandidateFilterProvider(func(_ context.Context, _ ChannelKind, model string) (CandidateFilterFunc, CandidateSelectionObserver) {
		return func(rows []ChannelInfo, _ func(ChannelInfo) *config.UpstreamConfig, _ func(ChannelInfo, *config.UpstreamConfig) bool) ([]ChannelInfo, error) {
			if model != "D" {
				t.Errorf("filtered source %q, want admitted source D", model)
			}
			return rows, nil
		}, func(uid string) string { observed = model + "/" + uid; return "rt_derived" }
	})
	ctx := WithCandidateRequestModels(context.Background(), func(*config.UpstreamConfig) []string { return []string{"A", "D"} })
	result, err := s.SelectChannelWithOptions(ctx, SelectionOptions{Kind: ChannelKindResponses, Model: "A"})
	if err != nil || result.ExecutionModel != "E" || observed != "D/derived" || result.AutopilotTraceUID != "rt_derived" {
		t.Fatalf("selection=%+v observed=%q err=%v", result, observed, err)
	}
}

func TestSchedulerRejectsUnmappedCandidateModel(t *testing.T) {
	for _, mapped := range []bool{false, true} {
		t.Run(map[bool]string{false: "unmapped", true: "manual"}[mapped], func(t *testing.T) {
			cfg := config.Config{ResponsesUpstream: []config.UpstreamConfig{{Name: "contract", ChannelUID: "ch_contract", BaseURL: "https://contract.invalid", APIKeys: []string{"fixture"}, Status: "active", ServiceType: "responses", SupportedModels: []string{"A"}}}}
			if mapped {
				cfg.ResponsesUpstream[0].ModelMapping = map[string]string{"A": "B"}
			}
			s, cleanup := newTestSchedulerWithBus(t, nil)
			defer cleanup()
			mm := metrics.NewMetricsManager()
			defer mm.Stop()
			s.responsesMetricsManager = mm
			s.configManager.ReloadFromMemory(&cfg)
			result, err := s.SelectChannelWithOptions(context.Background(), SelectionOptions{Kind: ChannelKindResponses, Model: "A", SmartFilter: func(_ context.Context, rows []ChannelInfo) []ChannelInfo { rows[0].ActualModel = "B"; return rows }})
			if mapped {
				if err != nil || result.ExecutionModel != "B" {
					t.Fatalf("manual mapping result=%+v err=%v", result, err)
				}
			} else if err == nil || result != nil {
				t.Fatalf("unmapped accepted result=%+v err=%v", result, err)
			}
		})
	}
}
