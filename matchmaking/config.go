package matchmaking

import (
	"errors"
	"fmt"
	"time"
)

var (
	ErrInvalidConfig   = errors.New("matchmaking: invalid configuration")
	ErrInvalidPlayer   = errors.New("matchmaking: invalid player")
	ErrDuplicatePlayer = errors.New("matchmaking: duplicate player id")
	ErrQueueFull       = errors.New("matchmaking: queue capacity reached")
)

// DefaultConfig returns a fair, bounded configuration suitable for tests and
// small services. Same-segment matching is the initial compatibility window;
// the window expands only while players continue waiting.
func DefaultConfig() Config {
	return Config{
		MatchSize:             2,
		Policy:                PolicyFairEquity,
		InitialTierGap:        0,
		MaxTierGap:            2,
		TierGapStep:           1,
		TierGapExpansion:      5 * time.Second,
		InitialRatingWindow:   200,
		MaxRatingWindow:       600,
		RatingWindowStep:      100,
		RatingWindowExpansion: 5 * time.Second,
		TargetSegmentWait:     5 * time.Second,
		Equity: EquityThresholds{
			MaxMeanWaitRatio: 1.25,
			MaxP95WaitRatio:  1.50,
		},
		Budget: Budget{
			MaxQueueSize:          10_000,
			MaxCandidatesPerTick:  10_000,
			MaxComparisonsPerTick: 200_000,
			MaxMatchesPerTick:     1_000,
		},
	}
}

// Normalize fills zero-valued optional fields and validates all bounds.
func (c Config) Normalize() (Config, error) {
	defaults := DefaultConfig()

	if c.MatchSize == 0 {
		c.MatchSize = defaults.MatchSize
	}
	if c.MatchSize < 2 {
		return c, fmt.Errorf("%w: matchSize must be at least 2", ErrInvalidConfig)
	}

	if c.Policy == "" {
		c.Policy = defaults.Policy
	}
	switch c.Policy {
	case PolicyFairEquity, PolicyFIFO, PolicyRankPriority:
	default:
		return c, fmt.Errorf("%w: unknown policy %q", ErrInvalidConfig, c.Policy)
	}

	if c.InitialTierGap < 0 || c.MaxTierGap < 0 {
		return c, fmt.Errorf("%w: tier gaps must be non-negative", ErrInvalidConfig)
	}
	if c.MaxTierGap < c.InitialTierGap {
		return c, fmt.Errorf("%w: maxTierGap (%d) is smaller than initialTierGap (%d)", ErrInvalidConfig, c.MaxTierGap, c.InitialTierGap)
	}
	if c.TierGapStep < 0 {
		return c, fmt.Errorf("%w: tierGapStep must be non-negative", ErrInvalidConfig)
	}
	if c.TierGapExpansion < 0 {
		return c, fmt.Errorf("%w: tierGapExpansion must be non-negative", ErrInvalidConfig)
	}

	if c.InitialRatingWindow < 0 || c.MaxRatingWindow < 0 {
		return c, fmt.Errorf("%w: rating windows must be non-negative", ErrInvalidConfig)
	}
	if c.MaxRatingWindow < c.InitialRatingWindow {
		return c, fmt.Errorf("%w: maxRatingWindow (%v) is smaller than initialRatingWindow (%v)", ErrInvalidConfig, c.MaxRatingWindow, c.InitialRatingWindow)
	}
	if c.RatingWindowStep < 0 {
		return c, fmt.Errorf("%w: ratingWindowStep must be non-negative", ErrInvalidConfig)
	}
	if c.RatingWindowExpansion < 0 {
		return c, fmt.Errorf("%w: ratingWindowExpansion must be non-negative", ErrInvalidConfig)
	}
	if c.TargetSegmentWait == 0 {
		c.TargetSegmentWait = defaults.TargetSegmentWait
	}

	if c.Equity.MaxMeanWaitRatio == 0 {
		c.Equity.MaxMeanWaitRatio = defaults.Equity.MaxMeanWaitRatio
	}
	if c.Equity.MaxP95WaitRatio == 0 {
		c.Equity.MaxP95WaitRatio = defaults.Equity.MaxP95WaitRatio
	}
	if c.Equity.MaxMeanWaitRatio < 1 || c.Equity.MaxP95WaitRatio < 1 {
		return c, fmt.Errorf("%w: wait ratio thresholds must be at least 1", ErrInvalidConfig)
	}

	if c.Budget.MaxQueueSize == 0 {
		c.Budget.MaxQueueSize = defaults.Budget.MaxQueueSize
	}
	if c.Budget.MaxCandidatesPerTick == 0 {
		c.Budget.MaxCandidatesPerTick = defaults.Budget.MaxCandidatesPerTick
	}
	if c.Budget.MaxComparisonsPerTick == 0 {
		c.Budget.MaxComparisonsPerTick = defaults.Budget.MaxComparisonsPerTick
	}
	if c.Budget.MaxMatchesPerTick == 0 {
		c.Budget.MaxMatchesPerTick = defaults.Budget.MaxMatchesPerTick
	}
	if c.Budget.MaxQueueSize < 1 || c.Budget.MaxCandidatesPerTick < 1 ||
		c.Budget.MaxComparisonsPerTick < 1 || c.Budget.MaxMatchesPerTick < 1 {
		return c, fmt.Errorf("%w: all budget limits must be positive", ErrInvalidConfig)
	}

	return c, nil
}
