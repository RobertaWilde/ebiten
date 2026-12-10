package matchmaking_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hajimehoshi/ebiten/v2/matchmaking"
)

var testBaseTime = time.Date(2026, 12, 11, 1, 0, 0, 0, time.UTC)

func testConfig(policy matchmaking.Policy) matchmaking.Config {
	cfg := matchmaking.DefaultConfig()
	cfg.Policy = policy
	cfg.Budget.MaxQueueSize = 256
	cfg.Budget.MaxCandidatesPerTick = 256
	cfg.Budget.MaxComparisonsPerTick = 100_000
	cfg.Budget.MaxMatchesPerTick = 4
	cfg.Equity = matchmaking.EquityThresholds{
		MaxMeanWaitRatio: 1.25,
		MaxP95WaitRatio:  1.50,
	}
	return cfg
}

func batchPlayers(tiers, perTier int) []matchmaking.Player {
	players := make([]matchmaking.Player, 0, tiers*perTier)
	for tier := 0; tier < tiers; tier++ {
		for index := 0; index < perTier; index++ {
			players = append(players, matchmaking.Player{
				ID:       fmt.Sprintf("tier-%d-player-%03d", tier, index),
				Tier:     tier,
				Rating:   float64(1000 + tier*500 + index),
				JoinedAt: testBaseTime,
			})
		}
	}
	return players
}

func runBatchScenario(t *testing.T, policy matchmaking.Policy, tiers, perTier, ticks int) *matchmaking.SimulationResult {
	t.Helper()
	spec := matchmaking.SimulationSpec{
		Start: testBaseTime,
		Step:  time.Second,
		Ticks: ticks,
		Arrivals: []matchmaking.TickArrival{
			{Tick: 0, Players: batchPlayers(tiers, perTier)},
		},
		Config: testConfig(policy),
	}
	result, err := matchmaking.RunSimulation(spec)
	if err != nil {
		t.Fatalf("RunSimulation() error = %v", err)
	}
	return result
}

func requireRule(t *testing.T, match matchmaking.Match, expected matchmaking.RuleID) matchmaking.RuleStep {
	t.Helper()
	for _, step := range match.Rules {
		if step.RuleID == expected {
			return step
		}
	}
	t.Fatalf("match %s missing rule %s; trace=%s", match.ID, expected, match.Explain())
	return matchmaking.RuleStep{}
}

func TestFairEquityBalancesSegmentWait(t *testing.T) {
	result := runBatchScenario(t, matchmaking.PolicyFairEquity, 4, 8, 4)

	if len(result.Remaining) != 0 {
		t.Fatalf("remaining players = %d, want 0", len(result.Remaining))
	}
	if wantMatches := 4 * 8 / 2; len(result.Matches) != wantMatches {
		t.Fatalf("matches = %d, want %d", len(result.Matches), wantMatches)
	}
	if !result.Report.WithinTolerance {
		t.Fatalf("fair report outside tolerance: %s", result.Report.Conclusion)
	}
	if result.Report.MeanWaitRatio != 1 {
		t.Fatalf("MeanWaitRatio = %v, want 1", result.Report.MeanWaitRatio)
	}
	if result.Report.P95WaitRatio != 1 {
		t.Fatalf("P95WaitRatio = %v, want 1", result.Report.P95WaitRatio)
	}

	wantMean := 1500 * time.Millisecond
	for _, stats := range result.Report.Segments {
		if stats.MeanWait != wantMean {
			t.Errorf("tier %d MeanWait = %v, want %v", stats.Tier, stats.MeanWait, wantMean)
		}
		if stats.P95Wait != 3*time.Second {
			t.Errorf("tier %d P95Wait = %v, want 3s", stats.Tier, stats.P95Wait)
		}
	}

	for _, match := range result.Matches {
		if match.DecisiveRule != matchmaking.RuleSegmentEquity {
			t.Errorf("match %s DecisiveRule = %s, want %s", match.ID, match.DecisiveRule, matchmaking.RuleSegmentEquity)
		}
		if len(match.Players) != 2 {
			t.Errorf("match %s players = %d, want 2", match.ID, len(match.Players))
		}
		requireRule(t, match, matchmaking.RuleSegmentEquity)
		requireRule(t, match, matchmaking.RuleWaitAging)
		requireRule(t, match, matchmaking.RuleFIFOOrder)
		requireRule(t, match, matchmaking.RuleRankCompatibility)
		requireRule(t, match, matchmaking.RuleResourceBudget)
		if explanation := match.Explain(); !strings.Contains(explanation, string(matchmaking.RuleSegmentEquity)) {
			t.Errorf("Explain() did not locate decisive rule: %s", explanation)
		}
	}

	limit := result.Spec.Config.Budget.MaxComparisonsPerTick
	for tickIndex, tick := range result.Ticks {
		if tick.Usage.Comparisons > limit {
			t.Errorf("tick %d comparisons = %d, exceeds cap %d", tickIndex, tick.Usage.Comparisons, limit)
		}
		if tick.Usage.MatchesCreated > result.Spec.Config.Budget.MaxMatchesPerTick {
			t.Errorf("tick %d matches = %d exceeds cap", tickIndex, tick.Usage.MatchesCreated)
		}
	}
}

func TestRankPriorityBiasIsAttributedToRankRule(t *testing.T) {
	result := runBatchScenario(t, matchmaking.PolicyRankPriority, 4, 8, 4)

	if len(result.Remaining) != 0 {
		t.Fatalf("remaining players = %d, want 0", len(result.Remaining))
	}
	if result.Report.WithinTolerance {
		t.Fatalf("legacy rank-first scenario should exceed equity tolerance: %s", result.Report.Conclusion)
	}
	if result.Report.PrimaryCause == nil {
		t.Fatalf("expected primary cause, report=%+v", result.Report)
	}
	if result.Report.PrimaryCause.RuleID != matchmaking.RuleRankPriorityOrder {
		t.Fatalf("PrimaryCause.RuleID = %s, want %s", result.Report.PrimaryCause.RuleID, matchmaking.RuleRankPriorityOrder)
	}
	if _, err := json.Marshal(result.Report); err != nil {
		t.Fatalf("BiasReport JSON marshal failed: %v", err)
	}
	correlation := result.Report.PrimaryCause.Evidence["tier_wait_correlation"]
	if correlation >= -0.9 {
		t.Fatalf("tier/wait correlation = %.3f, want strong negative", correlation)
	}

	rankTraceCount := 0
	for _, match := range result.Matches {
		if match.DecisiveRule == matchmaking.RuleRankPriorityOrder {
			rankTraceCount++
		}
		step := requireRule(t, match, matchmaking.RuleRankPriorityOrder)
		if step.Decision != "selected" {
			t.Errorf("rank rule decision = %q, want selected", step.Decision)
		}
	}
	if rankTraceCount == 0 {
		t.Fatal("no match used rank_priority_order as decisive rule")
	}

	var highMean, lowMean time.Duration
	for _, stats := range result.Report.Segments {
		switch stats.Tier {
		case 3:
			highMean = stats.MeanWait
		case 0:
			lowMean = stats.MeanWait
		}
	}
	if highMean != 0 || lowMean != 3*time.Second {
		t.Fatalf("legacy means high=%v low=%v, want high=0 low=3s", highMean, lowMean)
	}
}

func TestWaitExpansionOpensCrossSegmentCompatibility(t *testing.T) {
	cfg := matchmaking.DefaultConfig()
	cfg.Policy = matchmaking.PolicyFairEquity
	cfg.InitialTierGap = 0
	cfg.MaxTierGap = 2
	cfg.TierGapStep = 1
	cfg.TierGapExpansion = time.Second
	cfg.InitialRatingWindow = 0
	cfg.MaxRatingWindow = 0
	cfg.RatingWindowExpansion = 0
	cfg.Budget.MaxQueueSize = 10
	cfg.Budget.MaxCandidatesPerTick = 10

	matcher, err := matchmaking.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	base := testBaseTime
	if err := matcher.Add(matchmaking.Player{ID: "low", Tier: 0, JoinedAt: base}); err != nil {
		t.Fatal(err)
	}
	if err := matcher.Add(matchmaking.Player{ID: "high", Tier: 2, JoinedAt: base}); err != nil {
		t.Fatal(err)
	}

	var finalResult *matchmaking.Result
	for tick := 0; tick < 3; tick++ {
		now := base.Add(time.Duration(tick) * time.Second)
		finalResult, err = matcher.MatchAt(now)
		if err != nil {
			t.Fatal(err)
		}
		if tick < 2 && len(finalResult.Matches) != 0 {
			t.Fatalf("tick %d created %d matches before window expansion", tick, len(finalResult.Matches))
		}
	}

	if len(finalResult.Matches) != 1 {
		t.Fatalf("matches = %d, want 1; attempts=%+v", len(finalResult.Matches), finalResult.Attempts)
	}
	match := finalResult.Matches[0]
	if match.PrimaryTier != 0 {
		t.Fatalf("PrimaryTier = %d, want low segment anchor", match.PrimaryTier)
	}
	if len(match.Players) != 2 || match.Players[0].Tier != 0 || match.Players[1].Tier != 2 {
		t.Fatalf("match players = %+v, want tiers [0 2]", match.Players)
	}
	compatibility := requireRule(t, match, matchmaking.RuleRankCompatibility)
	if compatibility.Evidence["tier_gap_limit"] != 2 {
		t.Fatalf("tier_gap_limit = %v, want 2", compatibility.Evidence["tier_gap_limit"])
	}
}

func TestQueueCapacityAndDuplicateRejection(t *testing.T) {
	cfg := matchmaking.DefaultConfig()
	cfg.Budget.MaxQueueSize = 2
	matcher, err := matchmaking.New(cfg)
	if err != nil {
		t.Fatal(err)
	}

	players := []matchmaking.Player{
		{ID: "one", Tier: 0, JoinedAt: testBaseTime},
		{ID: "two", Tier: 1, JoinedAt: testBaseTime},
	}
	for _, player := range players {
		if err := matcher.Add(player); err != nil {
			t.Fatalf("Add(%q) error = %v", player.ID, err)
		}
	}

	err = matcher.Add(matchmaking.Player{ID: "three", Tier: 2, JoinedAt: testBaseTime})
	if !errors.Is(err, matchmaking.ErrQueueFull) {
		t.Fatalf("Add third error = %v, want ErrQueueFull", err)
	}
	err = matcher.Add(players[0])
	if !errors.Is(err, matchmaking.ErrDuplicatePlayer) {
		t.Fatalf("Add duplicate error = %v, want ErrDuplicatePlayer", err)
	}
	err = matcher.Add(matchmaking.Player{ID: "bad-rating", Rating: math.Inf(1)})
	if !errors.Is(err, matchmaking.ErrInvalidPlayer) {
		t.Fatalf("Add invalid rating error = %v, want ErrInvalidPlayer", err)
	}

	stats := matcher.Stats()
	if stats.QueueSize != 2 {
		t.Fatalf("QueueSize = %d, want 2", stats.QueueSize)
	}
	if stats.RejectedEnqueues != 1 {
		t.Fatalf("RejectedEnqueues = %d, want 1 (queue overflow only)", stats.RejectedEnqueues)
	}
	if !matcher.Remove("one") {
		t.Fatal("Remove(one) = false, want true")
	}
	if matcher.Remove("missing") {
		t.Fatal("Remove(missing) = true, want false")
	}
}

func TestComparisonBudgetIsHardCapped(t *testing.T) {
	cfg := matchmaking.DefaultConfig()
	cfg.Policy = matchmaking.PolicyFIFO
	cfg.Budget.MaxQueueSize = 10
	cfg.Budget.MaxCandidatesPerTick = 10
	cfg.Budget.MaxComparisonsPerTick = 1
	cfg.Budget.MaxMatchesPerTick = 10

	matcher, err := matchmaking.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 4; index++ {
		player := matchmaking.Player{
			ID:       fmt.Sprintf("player-%d", index),
			Tier:     0,
			Rating:   0,
			JoinedAt: testBaseTime,
		}
		if err := matcher.Add(player); err != nil {
			t.Fatal(err)
		}
	}

	result, err := matcher.MatchAt(testBaseTime.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if result.Usage.Comparisons > cfg.Budget.MaxComparisonsPerTick {
		t.Fatalf("comparisons = %d exceed hard cap %d", result.Usage.Comparisons, cfg.Budget.MaxComparisonsPerTick)
	}
	if len(result.Matches) != 1 {
		t.Fatalf("matches = %d, want 1", len(result.Matches))
	}
	if !result.BudgetExhausted || result.CapRule != matchmaking.RuleResourceBudget {
		t.Fatalf("budget flag=%v capRule=%q reason=%q", result.BudgetExhausted, result.CapRule, result.CapReason)
	}
	if stats := matcher.Stats(); stats.QueueSize != 2 {
		t.Fatalf("QueueSize = %d, want 2 unmatched players", stats.QueueSize)
	}
}

func TestMatchesPerTickBudgetIsHardCapped(t *testing.T) {
	cfg := matchmaking.DefaultConfig()
	cfg.Policy = matchmaking.PolicyFIFO
	cfg.Budget.MaxQueueSize = 10
	cfg.Budget.MaxCandidatesPerTick = 10
	cfg.Budget.MaxComparisonsPerTick = 100
	cfg.Budget.MaxMatchesPerTick = 1

	matcher, err := matchmaking.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 6; index++ {
		if err := matcher.Add(matchmaking.Player{
			ID:       fmt.Sprintf("player-%d", index),
			Tier:     0,
			JoinedAt: testBaseTime,
		}); err != nil {
			t.Fatal(err)
		}
	}

	result, err := matcher.MatchAt(testBaseTime.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if result.Usage.MatchesCreated != 1 || len(result.Matches) != 1 {
		t.Fatalf("created matches usage=%d result=%d, want 1", result.Usage.MatchesCreated, len(result.Matches))
	}
	if !result.BudgetExhausted || !strings.Contains(result.CapReason, "max matches") {
		t.Fatalf("expected max-match cap, got flag=%v reason=%q", result.BudgetExhausted, result.CapReason)
	}
}

func TestConcurrentAddAndMatchInvariant(t *testing.T) {
	cfg := matchmaking.DefaultConfig()
	cfg.Budget.MaxQueueSize = 10_000
	cfg.Budget.MaxCandidatesPerTick = 10_000
	cfg.Budget.MaxComparisonsPerTick = 1_000_000
	cfg.Budget.MaxMatchesPerTick = 1_000

	matcher, err := matchmaking.New(cfg)
	if err != nil {
		t.Fatal(err)
	}

	var waitGroup sync.WaitGroup
	for group := 0; group < 10; group++ {
		waitGroup.Add(1)
		go func(group int) {
			defer waitGroup.Done()
			for index := 0; index < 20; index++ {
				player := matchmaking.Player{
					ID:       fmt.Sprintf("group-%d-player-%d", group, index),
					Tier:     index % 4,
					Rating:   float64(index * 10),
					JoinedAt: testBaseTime,
				}
				if err := matcher.Add(player); err != nil {
					t.Errorf("Add(%s): %v", player.ID, err)
					return
				}
				if index%3 == 0 {
					if _, err := matcher.MatchAt(testBaseTime.Add(time.Duration(index+1) * time.Second)); err != nil {
						t.Errorf("MatchAt: %v", err)
					}
				}
			}
		}(group)
	}
	waitGroup.Wait()

	if _, err := matcher.MatchAt(testBaseTime.Add(100 * time.Second)); err != nil {
		t.Fatal(err)
	}
	stats := matcher.Stats()
	if stats.QueueSize+stats.TotalPlayersMatched != stats.TotalEnqueued {
		t.Fatalf("inventory mismatch: queue=%d matched=%d enqueued=%d", stats.QueueSize, stats.TotalPlayersMatched, stats.TotalEnqueued)
	}
}

func TestRuleDisplayNameCoversAllRuleIDs(t *testing.T) {
	ids := []matchmaking.RuleID{
		matchmaking.RuleQueueAdmission,
		matchmaking.RuleSegmentEquity,
		matchmaking.RuleWaitAging,
		matchmaking.RuleFIFOOrder,
		matchmaking.RuleRankPriorityOrder,
		matchmaking.RuleRankCompatibility,
		matchmaking.RuleMatchAssembly,
		matchmaking.RuleResourceBudget,
		matchmaking.RuleArrivalPattern,
	}
	for _, id := range ids {
		name := matchmaking.RuleDisplayName(id)
		if name == "" || name == string(id) {
			t.Errorf("RuleDisplayName(%q) = %q", id, name)
		}
	}
}
