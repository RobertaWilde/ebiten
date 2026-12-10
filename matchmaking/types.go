package matchmaking

import "time"

// Policy selects the anchor ordering used by a matching round.
type Policy string

const (
	// PolicyFairEquity interleaves rank segments and ages waiting players.
	PolicyFairEquity Policy = "fair_equity"
	// PolicyFIFO orders every queued player by enqueue time.
	PolicyFIFO Policy = "fifo"
	// PolicyRankPriority reproduces the legacy rank-descending ordering.
	PolicyRankPriority Policy = "rank_priority"
)

// RuleID is the stable identifier attached to every auditable decision step.
type RuleID string

const (
	RuleQueueAdmission    RuleID = "queue_admission"
	RuleSegmentEquity     RuleID = "segment_equity"
	RuleWaitAging         RuleID = "wait_aging"
	RuleFIFOOrder         RuleID = "fifo_order"
	RuleRankPriorityOrder RuleID = "rank_priority_order"
	RuleRankCompatibility RuleID = "rank_compatibility"
	RuleMatchAssembly     RuleID = "match_assembly"
	RuleResourceBudget    RuleID = "resource_budget"
	RuleArrivalPattern    RuleID = "arrival_pattern"
	RuleNoBias            RuleID = "no_dominant_bias_rule"
)

// Stage identifies where a rule participates in the pipeline.
type Stage string

const (
	StageAdmission Stage = "admission"
	StageOrdering  Stage = "ordering"
	StageFilter    Stage = "filter"
	StageSelection Stage = "selection"
	StageCapacity  Stage = "capacity"
	StageDiagnosis Stage = "diagnosis"
)

// Player is one queued matchmaking participant. Higher Tier means a higher
// rank segment. JoinedAt is the authoritative queue entry time.
type Player struct {
	ID         string            `json:"id"`
	Tier       int               `json:"tier"`
	Rating     float64           `json:"rating"`
	JoinedAt   time.Time         `json:"joinedAt"`
	Region     string            `json:"region,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// Budget defines hard resource bounds for queue memory and one matching tick.
type Budget struct {
	MaxQueueSize          int `json:"maxQueueSize"`
	MaxCandidatesPerTick  int `json:"maxCandidatesPerTick"`
	MaxComparisonsPerTick int `json:"maxComparisonsPerTick"`
	MaxMatchesPerTick     int `json:"maxMatchesPerTick"`
}

// EquityThresholds defines the accepted cross-segment wait deviation.
type EquityThresholds struct {
	MaxMeanWaitRatio float64 `json:"maxMeanWaitRatio"`
	MaxP95WaitRatio  float64 `json:"maxP95WaitRatio"`
}

// Config controls compatibility, fairness, and resource limits.
type Config struct {
	MatchSize             int              `json:"matchSize"`
	Policy                Policy           `json:"policy"`
	InitialTierGap        int              `json:"initialTierGap"`
	MaxTierGap            int              `json:"maxTierGap"`
	TierGapStep           int              `json:"tierGapStep"`
	TierGapExpansion      time.Duration    `json:"tierGapExpansion"`
	InitialRatingWindow   float64          `json:"initialRatingWindow"`
	MaxRatingWindow       float64          `json:"maxRatingWindow"`
	RatingWindowStep      float64          `json:"ratingWindowStep"`
	RatingWindowExpansion time.Duration    `json:"ratingWindowExpansion"`
	TargetSegmentWait     time.Duration    `json:"targetSegmentWait"`
	Equity                EquityThresholds `json:"equity"`
	Budget                Budget           `json:"budget"`
}

// RuleStep is one rule evaluation attached to a match or diagnosis.
type RuleStep struct {
	RuleID   RuleID             `json:"ruleId"`
	Stage    Stage              `json:"stage"`
	Decision string             `json:"decision"`
	Reason   string             `json:"reason"`
	Score    float64            `json:"score,omitempty"`
	Evidence map[string]float64 `json:"evidence,omitempty"`
	Details  map[string]string  `json:"details,omitempty"`
}

// Match is one completed matchmaking conclusion and its rule trace.
type Match struct {
	ID            string                   `json:"id"`
	Sequence      int                      `json:"sequence"`
	Players       []Player                 `json:"players"`
	AnchorID      string                   `json:"anchorId"`
	PrimaryTier   int                      `json:"primaryTier"`
	CreatedAt     time.Time                `json:"createdAt"`
	WaitDurations map[string]time.Duration `json:"waitDurations"`
	DecisiveRule  RuleID                   `json:"decisiveRule"`
	Rules         []RuleStep               `json:"rules"`
}

// Usage reports bounded work consumed by one tick.
type Usage struct {
	QueueSize         int  `json:"queueSize"`
	CandidatesScanned int  `json:"candidatesScanned"`
	Comparisons       int  `json:"comparisons"`
	RuleEvaluations   int  `json:"ruleEvaluations"`
	MatchesCreated    int  `json:"matchesCreated"`
	PlayersMatched    int  `json:"playersMatched"`
	BudgetCapped      bool `json:"budgetCapped"`
}

// Attempt records why an anchor either formed a match or remained queued.
type Attempt struct {
	AnchorID            string   `json:"anchorId"`
	Tier                int      `json:"tier"`
	Policy              Policy   `json:"policy"`
	CompatibilityChecks int      `json:"compatibilityChecks"`
	SelectedPlayerIDs   []string `json:"selectedPlayerIds"`
	Matched             bool     `json:"matched"`
	DecisiveRule        RuleID   `json:"decisiveRule"`
	Reason              string   `json:"reason"`
}

// SegmentPressure is the auditable fairness state for one rank segment.
type SegmentPressure struct {
	Tier           int           `json:"tier"`
	Players        int           `json:"players"`
	OldestWait     time.Duration `json:"oldestWait"`
	MeanWait       time.Duration `json:"meanWait"`
	EquityPriority float64       `json:"equityPriority"`
}

// Result is the complete conclusion of one matching tick.
type Result struct {
	At              time.Time         `json:"at"`
	Matches         []Match           `json:"matches"`
	Attempts        []Attempt         `json:"attempts"`
	SegmentPressure []SegmentPressure `json:"segmentPressure"`
	Usage           Usage             `json:"usage"`
	BudgetExhausted bool              `json:"budgetExhausted"`
	CapRule         RuleID            `json:"capRule,omitempty"`
	CapReason       string            `json:"capReason,omitempty"`
}

// Stats is a concurrency-safe aggregate view of the queue.
type Stats struct {
	QueueSize           int         `json:"queueSize"`
	TotalEnqueued       int         `json:"totalEnqueued"`
	TotalMatches        int         `json:"totalMatches"`
	TotalPlayersMatched int         `json:"totalPlayersMatched"`
	TotalComparisons    int         `json:"totalComparisons"`
	RejectedEnqueues    int         `json:"rejectedEnqueues"`
	ByTier              map[int]int `json:"byTier"`
}
