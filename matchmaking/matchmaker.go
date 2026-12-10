package matchmaking

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

type queuedPlayer struct {
	player   Player
	sequence uint64
}

// Matchmaker is a bounded, rule-auditable rank-segment matchmaking engine.
// A single MatchAt call performs one deterministic scheduling tick.
type Matchmaker struct {
	mu                  sync.RWMutex
	cfg                 Config
	entries             map[string]*queuedPlayer
	nextSequence        uint64
	nextMatchSequence   uint64
	totalEnqueued       int
	totalMatches        int
	totalPlayersMatched int
	totalComparisons    int
	rejectedEnqueues    int
}

// New creates a Matchmaker after validating and normalizing cfg.
func New(cfg Config) (*Matchmaker, error) {
	normalized, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	return &Matchmaker{
		cfg:     normalized,
		entries: make(map[string]*queuedPlayer),
	}, nil
}

// Config returns the normalized configuration in use.
func (m *Matchmaker) Config() Config {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cfg
}

// Add enqueues one player. It rejects duplicate IDs and queue overflow.
func (m *Matchmaker) Add(player Player) error {
	if err := validatePlayer(player); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.entries[player.ID]; exists {
		return fmt.Errorf("%w: %q", ErrDuplicatePlayer, player.ID)
	}
	if len(m.entries) >= m.cfg.Budget.MaxQueueSize {
		m.rejectedEnqueues++
		return fmt.Errorf("%w: queue=%d limit=%d", ErrQueueFull, len(m.entries), m.cfg.Budget.MaxQueueSize)
	}

	if player.JoinedAt.IsZero() {
		player.JoinedAt = time.Now()
	}
	m.nextSequence++
	m.entries[player.ID] = &queuedPlayer{player: player, sequence: m.nextSequence}
	m.totalEnqueued++
	return nil
}

// Remove cancels a queued player. It reports whether the ID was present.
func (m *Matchmaker) Remove(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.entries[id]
	if ok {
		delete(m.entries, id)
	}
	return ok
}

// Queue returns a stable copy of all queued players in insertion order.
func (m *Matchmaker) Queue() []Player {
	m.mu.RLock()
	defer m.mu.RUnlock()

	items := make([]*queuedPlayer, 0, len(m.entries))
	for _, entry := range m.entries {
		items = append(items, entry)
	}
	sort.SliceStable(items, func(i, j int) bool {
		return items[i].sequence < items[j].sequence
	})

	players := make([]Player, len(items))
	for i, entry := range items {
		players[i] = entry.player
	}
	return players
}

// Stats returns queue and lifetime counters.
func (m *Matchmaker) Stats() Stats {
	m.mu.RLock()
	defer m.mu.RUnlock()

	byTier := make(map[int]int)
	for _, entry := range m.entries {
		byTier[entry.player.Tier]++
	}
	return Stats{
		QueueSize:           len(m.entries),
		TotalEnqueued:       m.totalEnqueued,
		TotalMatches:        m.totalMatches,
		TotalPlayersMatched: m.totalPlayersMatched,
		TotalComparisons:    m.totalComparisons,
		RejectedEnqueues:    m.rejectedEnqueues,
		ByTier:              byTier,
	}
}

// Match runs one tick at the current wall clock.
func (m *Matchmaker) Match() (*Result, error) {
	return m.MatchAt(time.Now())
}

// MatchAt runs one deterministic tick at now.
func (m *Matchmaker) MatchAt(now time.Time) (*Result, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if now.IsZero() {
		now = time.Now()
	}

	result := &Result{At: now}
	usage := Usage{QueueSize: len(m.entries)}
	if len(m.entries) == 0 {
		result.Usage = usage
		return result, nil
	}

	candidates := make([]*queuedPlayer, 0, len(m.entries))
	for _, entry := range m.entries {
		candidates = append(candidates, entry)
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].sequence < candidates[j].sequence
	})

	if limit := m.cfg.Budget.MaxCandidatesPerTick; len(candidates) > limit {
		candidates = candidates[:limit]
		usage.CandidatesScanned = limit
		usage.BudgetCapped = true
		result.BudgetExhausted = true
		result.CapRule = RuleResourceBudget
		result.CapReason = fmt.Sprintf("candidate scan cap %d reached", limit)
	} else {
		usage.CandidatesScanned = len(candidates)
	}
	usage.RuleEvaluations += usage.CandidatesScanned

	pressures := segmentPressures(candidates, now, m.cfg.TargetSegmentWait)
	result.SegmentPressure = pressures
	orderedTiers := make([]int, 0, len(pressures))
	pressureByTier := make(map[int]SegmentPressure, len(pressures))
	for _, pressure := range pressures {
		orderedTiers = append(orderedTiers, pressure.Tier)
		pressureByTier[pressure.Tier] = pressure
	}

	anchors := anchorOrder(candidates, pressures, m.cfg.Policy)
	orderedPartners := partnerPriorityOrder(candidates, now)
	candidatesByTier := make(map[int][]*queuedPlayer)
	for _, candidate := range orderedPartners {
		tier := candidate.player.Tier
		candidatesByTier[tier] = append(candidatesByTier[tier], candidate)
	}

	for anchorPosition, anchor := range anchors {
		if usage.MatchesCreated >= m.cfg.Budget.MaxMatchesPerTick {
			m.markCap(result, &usage, RuleResourceBudget, fmt.Sprintf("max matches per tick (%d) reached", m.cfg.Budget.MaxMatchesPerTick))
			break
		}
		if usage.Comparisons >= m.cfg.Budget.MaxComparisonsPerTick {
			m.markCap(result, &usage, RuleResourceBudget, fmt.Sprintf("comparison cap per tick (%d) reached", m.cfg.Budget.MaxComparisonsPerTick))
			break
		}

		currentAnchor, ok := m.entries[anchor.player.ID]
		if !ok {
			continue
		}
		anchor = currentAnchor

		gapLimit, ratingLimit := compatibilityWindow(anchor.player, now, m.cfg)
		chosen := map[string]struct{}{anchor.player.ID: {}}
		partnerMembers, checks, rejectedByTier, rejectedByRating, comparisonCapHit := m.selectPartners(
			anchor,
			candidatesByTier,
			chosen,
			m.cfg.MatchSize,
			gapLimit,
			ratingLimit,
			&usage,
		)
		members := append([]*queuedPlayer{anchor}, partnerMembers...)

		attempt := Attempt{
			AnchorID:            anchor.player.ID,
			Tier:                anchor.player.Tier,
			Policy:              m.cfg.Policy,
			CompatibilityChecks: checks,
			DecisiveRule:        decisiveRule(m.cfg.Policy),
		}

		if len(members) == m.cfg.MatchSize {
			m.nextMatchSequence++
			match := buildMatch(
				m.cfg,
				int(m.nextMatchSequence),
				members,
				anchor,
				now,
				anchorPosition,
				orderedTiers,
				pressureByTier[anchor.player.Tier],
				checks,
				rejectedByTier,
				rejectedByRating,
				countCrossTierPartners(members, anchor),
				usage,
			)

			for _, member := range members {
				delete(m.entries, member.player.ID)
			}
			result.Matches = append(result.Matches, match)
			usage.MatchesCreated++
			usage.PlayersMatched += len(members)
			m.totalMatches++
			m.totalPlayersMatched += len(members)

			attempt.Matched = true
			attempt.SelectedPlayerIDs = make([]string, len(members))
			for i, member := range members {
				attempt.SelectedPlayerIDs[i] = member.player.ID
			}
			attempt.Reason = fmt.Sprintf("%s assembled %d compatible players", match.DecisiveRule, m.cfg.MatchSize)
		} else {
			attempt.Matched = false
			if comparisonCapHit {
				m.markCap(result, &usage, RuleResourceBudget, "comparison cap stopped compatibility search before enough players")
				attempt.Reason = "resource_budget stopped compatibility search before enough compatible players"
			} else {
				attempt.Reason = "rank_compatibility found fewer than MatchSize compatible players"
			}
		}

		result.Attempts = append(result.Attempts, attempt)
		if comparisonCapHit {
			break
		}
	}

	m.totalComparisons += usage.Comparisons
	result.Usage = usage
	return result, nil
}

func (m *Matchmaker) markCap(result *Result, usage *Usage, rule RuleID, reason string) {
	usage.BudgetCapped = true
	result.BudgetExhausted = true
	result.CapRule = rule
	result.CapReason = reason
}

func validatePlayer(player Player) error {
	if strings.TrimSpace(player.ID) == "" {
		return fmt.Errorf("%w: id is empty", ErrInvalidPlayer)
	}
	if math.IsNaN(player.Rating) || math.IsInf(player.Rating, 0) {
		return fmt.Errorf("%w: rating for %q must be finite", ErrInvalidPlayer, player.ID)
	}
	return nil
}

func waitFor(player Player, now time.Time) time.Duration {
	wait := now.Sub(player.JoinedAt)
	if wait < 0 {
		return 0
	}
	return wait
}

func segmentPressures(candidates []*queuedPlayer, now time.Time, target time.Duration) []SegmentPressure {
	waitsByTier := make(map[int][]time.Duration)
	for _, candidate := range candidates {
		tier := candidate.player.Tier
		waitsByTier[tier] = append(waitsByTier[tier], waitFor(candidate.player, now))
	}

	pressures := make([]SegmentPressure, 0, len(waitsByTier))
	for tier, waits := range waitsByTier {
		var sum time.Duration
		oldest := time.Duration(0)
		for _, wait := range waits {
			sum += wait
			if wait > oldest {
				oldest = wait
			}
		}
		mean := sum / time.Duration(len(waits))
		targetSeconds := target.Seconds()
		priority := mean.Seconds() +
			2*math.Max(0, mean.Seconds()-targetSeconds) +
			0.1*oldest.Seconds()

		pressures = append(pressures, SegmentPressure{
			Tier:           tier,
			Players:        len(waits),
			OldestWait:     oldest,
			MeanWait:       mean,
			EquityPriority: priority,
		})
	}

	sort.SliceStable(pressures, func(i, j int) bool {
		if pressures[i].EquityPriority != pressures[j].EquityPriority {
			return pressures[i].EquityPriority > pressures[j].EquityPriority
		}
		return pressures[i].Tier < pressures[j].Tier
	})
	return pressures
}

func anchorOrder(candidates []*queuedPlayer, pressures []SegmentPressure, policy Policy) []*queuedPlayer {
	ordered := append([]*queuedPlayer(nil), candidates...)

	switch policy {
	case PolicyRankPriority:
		sort.SliceStable(ordered, func(i, j int) bool {
			left := ordered[i].player
			right := ordered[j].player
			if left.Tier != right.Tier {
				return left.Tier > right.Tier
			}
			if left.Rating != right.Rating {
				return left.Rating > right.Rating
			}
			return enqueueLess(ordered[i], ordered[j])
		})
		return ordered

	case PolicyFIFO:
		sort.SliceStable(ordered, func(i, j int) bool {
			return enqueueLess(ordered[i], ordered[j])
		})
		return ordered

	default:
		byTier := make(map[int][]*queuedPlayer)
		for _, candidate := range candidates {
			tier := candidate.player.Tier
			byTier[tier] = append(byTier[tier], candidate)
		}
		for tier := range byTier {
			sort.SliceStable(byTier[tier], func(i, j int) bool {
				return enqueueLess(byTier[tier][i], byTier[tier][j])
			})
		}

		orderedTiers := make([]int, 0, len(pressures))
		maximumLength := 0
		for _, pressure := range pressures {
			orderedTiers = append(orderedTiers, pressure.Tier)
			if len(byTier[pressure.Tier]) > maximumLength {
				maximumLength = len(byTier[pressure.Tier])
			}
		}

		interleaved := make([]*queuedPlayer, 0, len(candidates))
		for round := 0; round < maximumLength; round++ {
			for _, tier := range orderedTiers {
				layer := byTier[tier]
				if round < len(layer) {
					interleaved = append(interleaved, layer[round])
				}
			}
		}
		return interleaved
	}
}

func partnerPriorityOrder(candidates []*queuedPlayer, now time.Time) []*queuedPlayer {
	ordered := append([]*queuedPlayer(nil), candidates...)
	sort.SliceStable(ordered, func(i, j int) bool {
		leftWait := waitFor(ordered[i].player, now)
		rightWait := waitFor(ordered[j].player, now)
		if leftWait != rightWait {
			return leftWait > rightWait
		}
		return enqueueLess(ordered[i], ordered[j])
	})
	return ordered
}

func enqueueLess(left, right *queuedPlayer) bool {
	if !left.player.JoinedAt.Equal(right.player.JoinedAt) {
		return left.player.JoinedAt.Before(right.player.JoinedAt)
	}
	if left.sequence != right.sequence {
		return left.sequence < right.sequence
	}
	return left.player.ID < right.player.ID
}

func compatibilityWindow(player Player, now time.Time, cfg Config) (int, float64) {
	age := waitFor(player, now)
	expansions := 0
	if cfg.TierGapExpansion > 0 {
		expansions = int(age / cfg.TierGapExpansion)
	}

	tierGap := cfg.InitialTierGap + expansions*cfg.TierGapStep
	if tierGap > cfg.MaxTierGap {
		tierGap = cfg.MaxTierGap
	}

	ratingWindow := cfg.InitialRatingWindow
	if cfg.RatingWindowExpansion > 0 {
		ratingWindow += float64(expansions) * cfg.RatingWindowStep
	}
	if ratingWindow > cfg.MaxRatingWindow {
		ratingWindow = cfg.MaxRatingWindow
	}
	return tierGap, ratingWindow
}

func compatible(anchor, candidate Player, tierGapLimit int, ratingWindow float64) bool {
	if absInt(anchor.Tier-candidate.Tier) > tierGapLimit {
		return false
	}
	return math.Abs(anchor.Rating-candidate.Rating) <= ratingWindow
}

// selectPartners prefers the anchor's own segment, then nearby segments by
// rank distance. This prevents fair anchor rotation from being undone by a
// global partner scan that consumes lower-segment players first.
func (m *Matchmaker) selectPartners(
	anchor *queuedPlayer,
	candidatesByTier map[int][]*queuedPlayer,
	chosen map[string]struct{},
	matchSize int,
	tierGapLimit int,
	ratingWindow float64,
	usage *Usage,
) ([]*queuedPlayer, int, int, int, bool) {
	eligibleTiers := make([]int, 0)
	for tier := range candidatesByTier {
		if absInt(tier-anchor.player.Tier) <= tierGapLimit {
			eligibleTiers = append(eligibleTiers, tier)
		}
	}
	sort.SliceStable(eligibleTiers, func(i, j int) bool {
		distanceLeft := absInt(eligibleTiers[i] - anchor.player.Tier)
		distanceRight := absInt(eligibleTiers[j] - anchor.player.Tier)
		if distanceLeft != distanceRight {
			return distanceLeft < distanceRight
		}
		return eligibleTiers[i] < eligibleTiers[j]
	})

	partners := make([]*queuedPlayer, 0, matchSize-1)
	checks := 0
	rejectedByTier := 0
	rejectedByRating := 0
	capHit := false

	for _, tier := range eligibleTiers {
		for _, candidate := range candidatesByTier[tier] {
			if len(partners) >= matchSize-1 {
				return partners, checks, rejectedByTier, rejectedByRating, false
			}
			if candidate.player.ID == anchor.player.ID {
				continue
			}
			if _, alreadyChosen := chosen[candidate.player.ID]; alreadyChosen {
				continue
			}
			if _, stillQueued := m.entries[candidate.player.ID]; !stillQueued {
				continue
			}
			if usage.Comparisons >= m.cfg.Budget.MaxComparisonsPerTick {
				return partners, checks, rejectedByTier, rejectedByRating, true
			}

			usage.Comparisons++
			usage.RuleEvaluations++
			checks++

			if compatible(anchor.player, candidate.player, tierGapLimit, ratingWindow) {
				partners = append(partners, candidate)
				chosen[candidate.player.ID] = struct{}{}
				continue
			}
			if absInt(anchor.player.Tier-candidate.player.Tier) > tierGapLimit {
				rejectedByTier++
			} else {
				rejectedByRating++
			}
		}
	}

	return partners, checks, rejectedByTier, rejectedByRating, capHit
}

func countCrossTierPartners(members []*queuedPlayer, anchor *queuedPlayer) int {
	crossTier := 0
	for _, member := range members[1:] {
		if member.player.Tier != anchor.player.Tier {
			crossTier++
		}
	}
	return crossTier
}

func absInt(value int) int {
	if value < 0 {
		return -value
	}
	return value
}

func decisiveRule(policy Policy) RuleID {
	switch policy {
	case PolicyRankPriority:
		return RuleRankPriorityOrder
	case PolicyFIFO:
		return RuleFIFOOrder
	default:
		return RuleSegmentEquity
	}
}

func orderingReason(policy Policy) string {
	switch policy {
	case PolicyRankPriority:
		return "anchors are sorted by higher tier and rating first; waiting time is only a tie-breaker"
	case PolicyFIFO:
		return "anchors are selected by earliest enqueue time across all segments"
	default:
		return "segments are interleaved by wait-equity pressure; oldest players win inside each segment"
	}
}

func buildMatch(
	cfg Config,
	sequence int,
	members []*queuedPlayer,
	anchor *queuedPlayer,
	now time.Time,
	anchorPosition int,
	orderedTiers []int,
	pressure SegmentPressure,
	compatibilityChecks int,
	rejectedByTier int,
	rejectedByRating int,
	crossTierPartners int,
	usage Usage,
) Match {
	players := make([]Player, len(members))
	waits := make(map[string]time.Duration, len(members))
	for i, member := range members {
		players[i] = member.player
		waits[member.player.ID] = waitFor(member.player, now)
	}

	tierGapLimit, ratingWindow := compatibilityWindow(anchor.player, now, cfg)
	tierPosition := 0
	for position, tier := range orderedTiers {
		if tier == anchor.player.Tier {
			tierPosition = position + 1
			break
		}
	}
	anchorWait := waits[anchor.player.ID]
	decisive := decisiveRule(cfg.Policy)

	rules := []RuleStep{
		{
			RuleID:   RuleQueueAdmission,
			Stage:    StageAdmission,
			Decision: "accepted",
			Reason:   "all members passed identity and finite-rating validation and the queue capacity bound",
			Evidence: map[string]float64{
				"players":    float64(len(members)),
				"queue_size": float64(usage.QueueSize),
			},
		},
	}

	if cfg.Policy == PolicyFairEquity {
		rules = append(rules,
			RuleStep{
				RuleID:   RuleSegmentEquity,
				Stage:    StageOrdering,
				Decision: "selected",
				Score:    pressure.EquityPriority,
				Reason:   "segment pressure orders tiers by mean and starved wait; equal pressure chooses the lower tier first",
				Evidence: map[string]float64{
					"anchor_tier":             float64(anchor.player.Tier),
					"segment_order_position":  float64(tierPosition),
					"segment_players":         float64(pressure.Players),
					"mean_wait_seconds":       pressure.MeanWait.Seconds(),
					"oldest_wait_seconds":     pressure.OldestWait.Seconds(),
					"equity_priority":         pressure.EquityPriority,
					"anchor_position_in_tick": float64(anchorPosition),
				},
			},
			RuleStep{
				RuleID:   RuleWaitAging,
				Stage:    StageOrdering,
				Decision: "applied",
				Score:    anchorWait.Seconds(),
				Reason:   "waiting duration increases urgency and expands the allowed rank window",
				Evidence: map[string]float64{
					"anchor_wait_seconds": anchorWait.Seconds(),
					"target_wait_seconds": cfg.TargetSegmentWait.Seconds(),
				},
			},
			RuleStep{
				RuleID:   RuleFIFOOrder,
				Stage:    StageOrdering,
				Decision: "applied",
				Reason:   "inside a segment the oldest enqueued player is the anchor; rank does not override queue age",
				Evidence: map[string]float64{
					"insertion_sequence":  float64(anchor.sequence),
					"anchor_wait_seconds": anchorWait.Seconds(),
				},
			},
		)
	} else if cfg.Policy == PolicyFIFO {
		rules = append(rules,
			RuleStep{
				RuleID:   RuleWaitAging,
				Stage:    StageOrdering,
				Decision: "applied",
				Score:    anchorWait.Seconds(),
				Reason:   "FIFO ordering uses enqueue age as the primary anchor key",
				Evidence: map[string]float64{"anchor_wait_seconds": anchorWait.Seconds()},
			},
			RuleStep{
				RuleID:   RuleFIFOOrder,
				Stage:    StageOrdering,
				Decision: "selected",
				Reason:   orderingReason(cfg.Policy),
				Evidence: map[string]float64{
					"insertion_sequence":  float64(anchor.sequence),
					"anchor_wait_seconds": anchorWait.Seconds(),
				},
			},
		)
	} else {
		rules = append(rules,
			RuleStep{
				RuleID:   RuleRankPriorityOrder,
				Stage:    StageOrdering,
				Decision: "selected",
				Score:    anchor.player.Rating,
				Reason:   orderingReason(cfg.Policy),
				Evidence: map[string]float64{
					"anchor_tier":             float64(anchor.player.Tier),
					"anchor_rating":           anchor.player.Rating,
					"anchor_wait_seconds":     anchorWait.Seconds(),
					"anchor_position_in_tick": float64(anchorPosition),
				},
			},
			RuleStep{
				RuleID:   RuleWaitAging,
				Stage:    StageOrdering,
				Decision: "not_primary",
				Reason:   "the legacy rank-first policy keeps waiting time subordinate to tier and rating",
				Evidence: map[string]float64{"anchor_wait_seconds": anchorWait.Seconds()},
			},
		)
	}

	rules = append(rules,
		RuleStep{
			RuleID:   RuleRankCompatibility,
			Stage:    StageFilter,
			Decision: "applied",
			Reason:   fmt.Sprintf("compatibility allows tier gap <= %d and rating distance <= %.1f; the window grows with wait", tierGapLimit, ratingWindow),
			Evidence: map[string]float64{
				"compatibility_checks": float64(compatibilityChecks),
				"rejected_by_tier":     float64(rejectedByTier),
				"rejected_by_rating":   float64(rejectedByRating),
				"cross_tier_partners":  float64(crossTierPartners),
				"tier_gap_limit":       float64(tierGapLimit),
				"rating_window":        ratingWindow,
			},
		},
		RuleStep{
			RuleID:   RuleMatchAssembly,
			Stage:    StageSelection,
			Decision: "selected",
			Reason:   fmt.Sprintf("assembled exactly %d compatible players into match %06d", cfg.MatchSize, sequence),
			Evidence: map[string]float64{
				"required_players": float64(cfg.MatchSize),
				"selected_players": float64(len(members)),
			},
		},
		RuleStep{
			RuleID:   RuleResourceBudget,
			Stage:    StageCapacity,
			Decision: "applied",
			Reason:   "tick work stayed within the configured queue, candidate, comparison, and match caps",
			Evidence: map[string]float64{
				"queue_size":             float64(usage.QueueSize),
				"candidates_scanned":     float64(usage.CandidatesScanned),
				"comparisons_used":       float64(usage.Comparisons),
				"comparison_limit":       float64(cfg.Budget.MaxComparisonsPerTick),
				"matches_created_before": float64(usage.MatchesCreated),
				"match_limit":            float64(cfg.Budget.MaxMatchesPerTick),
			},
		},
	)

	return Match{
		ID:            fmt.Sprintf("match-%06d", sequence),
		Sequence:      sequence,
		Players:       players,
		AnchorID:      anchor.player.ID,
		PrimaryTier:   anchor.player.Tier,
		CreatedAt:     now,
		WaitDurations: waits,
		DecisiveRule:  decisive,
		Rules:         rules,
	}
}

// Explain returns a human-readable, rule-by-rule conclusion for a match.
func (match Match) Explain() string {
	var builder strings.Builder
	fmt.Fprintf(&builder, "%s: %d players, anchor=%s, primaryTier=%d, decisiveRule=%s",
		match.ID, len(match.Players), match.AnchorID, match.PrimaryTier, match.DecisiveRule)
	for _, step := range match.Rules {
		fmt.Fprintf(&builder, "\n- [%s/%s] %s: %s", step.RuleID, step.Stage, step.Decision, step.Reason)
	}
	return builder.String()
}
