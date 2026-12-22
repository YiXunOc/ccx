package autopilot

// CapabilitySupport distinguishes an explicit capability result from missing evidence.
type CapabilitySupport uint8

const (
	CapabilitySupportUnknown CapabilitySupport = iota
	CapabilitySupportSupported
	CapabilitySupportUnsupported
)

func (s CapabilitySupport) String() string {
	switch s {
	case CapabilitySupportSupported:
		return "supported"
	case CapabilitySupportUnsupported:
		return "unsupported"
	default:
		return "unknown"
	}
}

func mergeCapabilitySupport(current, evidence CapabilitySupport) CapabilitySupport {
	if current == CapabilitySupportUnsupported {
		return current
	}
	if evidence == CapabilitySupportUnsupported || evidence == CapabilitySupportSupported {
		return evidence
	}
	return current
}

// CandidateCapabilities 候选渠道/endpoint 的能力子集，供硬约束检查使用。
type CandidateCapabilities struct {
	ToolCallSupport  CapabilitySupport
	ReasoningSupport CapabilitySupport
	// SupportsReasoning 保留旧调用方兼容；仅 true 映射为 supported，false 不再表示 unsupported。
	SupportsReasoning     bool
	SupportsSeverityClass bool // 能否完成格式约束型安全分类请求（未知=true，仅实测负结论收紧）
	ContextWindowTokens   int  // 0 = 未知，未知时不做上下文过滤（避免误杀无画像新渠道）
}

// CapabilityFloorReasons 检查候选是否满足请求的能力下界，返回不满足的原因列表（空=通过）。
// 与现有 vision 硬约束风格一致：不满足时返回非空 reasons，调用方据此过滤掉该候选。
func CapabilityFloorReasons(caps CandidateCapabilities, profile *RequestProfile) []string {
	var reasons []string

	// 工具调用硬约束
	if profile.ToolUseNeed && caps.ToolCallSupport == CapabilitySupportUnsupported {
		reasons = append(reasons, "工具调用能力不满足")
	}

	// 推理硬约束：只有明确 unsupported 才过滤；unknown 必须放行。
	if profile.ReasoningNeed && caps.ReasoningSupport == CapabilitySupportUnsupported {
		reasons = append(reasons, "推理能力不满足")
	}

	// 安全分类硬约束：格式约束型分类请求实测无法正确完成的渠道×模型。
	// SupportsSeverityClass 默认 true（静态注册表无此维度），只有运行期学到
	// 负结论（TraitNoSeverityClass）才会变 false，因此该约束零记忆时零影响。
	if profile.SeverityClassNeed && !caps.SupportsSeverityClass {
		reasons = append(reasons, "安全分类格式能力不满足")
	}

	// 上下文容量由真实上游请求判断；不在 Autopilot 候选阶段使用本地窗口画像过滤。
	// ContextWindowTokens 保留在画像中供观测/诊断使用，但不作为路由硬约束。

	return reasons
}

// MinQualityTierReasons 检查候选质量档位是否满足最低要求。
// candidate < minRequired 时返回原因列表（空=通过）。
// 相等（刚好满足）不算不满足，返回空。
// 使用 channel_profile.go 中已有的 qualityTierRank 进行档位比较。
func MinQualityTierReasons(candidateQuality QualityTier, minRequired QualityTier) []string {
	if qualityTierRank(candidateQuality) < qualityTierRank(minRequired) {
		return []string{"质量档位不满足最低要求"}
	}
	return nil
}
