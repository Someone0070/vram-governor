package workloads

import (
	"strings"
	"vram-governor/internal/domain"
)

// Recompute phase rates from raw gateway timing, including historical rows
// written when both phase fields used the full request duration.
func normalizeWallClockPerformance(p *domain.ExecutionPerformance) {
	if p == nil || !strings.HasPrefix(p.Source, "gateway_wall_clock") {
		return
	}
	p.PromptTPS, p.DecodeTPS = 0, 0
	if p.TTFTMS > 0 && p.TTFTMS <= p.DurationMS {
		if p.PromptTokens > 0 {
			p.PromptTPS = float64(p.PromptTokens) * 1000 / p.TTFTMS
		}
		if p.CompletionTokens > 0 && p.DurationMS > p.TTFTMS {
			p.DecodeTPS = float64(p.CompletionTokens) * 1000 / (p.DurationMS - p.TTFTMS)
		}
	}
}
