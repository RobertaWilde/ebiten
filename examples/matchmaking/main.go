package main

import (
	"fmt"
	"os"
	"time"

	"github.com/hajimehoshi/ebiten/v2/matchmaking"
)

const (
	tierCount       = 4
	playersPerTier  = 60
	simulationTicks = 30
	matchesPerTick  = 4
	comparisonCap   = 200_000
	queueCapacity   = 512
	meanRatioLimit  = 1.25
	p95RatioLimit   = 1.50
)

func main() {
	base := time.Date(2026, 12, 11, 1, 0, 0, 0, time.UTC)
	players := make([]matchmaking.Player, 0, tierCount*playersPerTier)

	for tier := 0; tier < tierCount; tier++ {
		for index := 0; index < playersPerTier; index++ {
			players = append(players, matchmaking.Player{
				ID:       fmt.Sprintf("tier-%d-player-%03d", tier, index),
				Tier:     tier,
				Rating:   float64(1000 + tier*500 + index),
				JoinedAt: base,
			})
		}
	}
	arrivals := []matchmaking.TickArrival{{Tick: 0, Players: players}}

	var fairResult *matchmaking.SimulationResult
	failures := 0

	policies := []matchmaking.Policy{
		matchmaking.PolicyRankPriority,
		matchmaking.PolicyFairEquity,
	}
	for _, policy := range policies {
		cfg := matchmaking.DefaultConfig()
		cfg.Policy = policy
		cfg.Budget.MaxQueueSize = queueCapacity
		cfg.Budget.MaxCandidatesPerTick = queueCapacity
		cfg.Budget.MaxComparisonsPerTick = comparisonCap
		cfg.Budget.MaxMatchesPerTick = matchesPerTick
		cfg.Equity = matchmaking.EquityThresholds{
			MaxMeanWaitRatio: meanRatioLimit,
			MaxP95WaitRatio:  p95RatioLimit,
		}

		result, err := matchmaking.RunSimulation(matchmaking.SimulationSpec{
			Start:    base,
			Step:     time.Second,
			Ticks:    simulationTicks,
			Arrivals: arrivals,
			Config:   cfg,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "run %s: %v\n", policy, err)
			os.Exit(2)
		}
		if policy == matchmaking.PolicyFairEquity {
			fairResult = result
		}

		fmt.Printf("POLICY=%s\n", policy)
		fmt.Printf("  resource_caps: queue=%d candidates/tick=%d comparisons/tick=%d matches/tick=%d\n",
			queueCapacity, queueCapacity, comparisonCap, matchesPerTick)
		fmt.Printf("  result: players=%d matches=%d remaining=%d ticks=%d\n",
			len(players), len(result.Matches), len(result.Remaining), simulationTicks)
		for _, stats := range result.Report.Segments {
			fmt.Printf("  segment tier=%d count=%d mean_wait=%s p95_wait=%s max_wait=%s\n",
				stats.Tier, stats.Count, stats.MeanWait, stats.P95Wait, stats.MaxWait)
		}
		fmt.Printf("  equity: pass=%v mean_ratio=%.4f p95_ratio=%.4f limits=[%.2f,%.2f]\n",
			result.Report.WithinTolerance,
			result.Report.MeanWaitRatio,
			result.Report.P95WaitRatio,
			meanRatioLimit,
			p95RatioLimit,
		)
		if result.Report.PrimaryCause != nil {
			cause := result.Report.PrimaryCause
			fmt.Printf("  primary_rule=%s rule_name=%s severity=%s contribution=%.2f correlation=%.3f\n",
				cause.RuleID, cause.RuleName, cause.Severity, cause.Contribution,
				cause.Evidence["tier_wait_correlation"])
		} else {
			fmt.Println("  primary_rule=-")
		}
		fmt.Printf("  conclusion=%s\n", result.Report.Conclusion)

		switch policy {
		case matchmaking.PolicyRankPriority:
			if result.Report.WithinTolerance || result.Report.PrimaryCause == nil ||
				result.Report.PrimaryCause.RuleID != matchmaking.RuleRankPriorityOrder {
				fmt.Fprintln(os.Stderr, "legacy scenario did not reproduce and attribute rank-first bias")
				failures++
			}
		case matchmaking.PolicyFairEquity:
			if !result.Report.WithinTolerance || len(result.Remaining) != 0 {
				fmt.Fprintln(os.Stderr, "fair scenario did not satisfy the wait-equity gate")
				failures++
			}
		}
		fmt.Println()
	}

	fmt.Println("SAMPLE_FAIR_MATCH_RULE_TRACE")
	fmt.Println(fairResult.Matches[0].Explain())
	fmt.Println()

	if failures > 0 {
		fmt.Fprintln(os.Stderr, "DEMO_CHECK=fail")
		os.Exit(1)
	}
	fmt.Println("DEMO_CHECK=pass: legacy bias is localized to rank_priority_order; fair policy meets equity and budget gates")
}
