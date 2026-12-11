package bansync

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"time"
)

const (
	// PropagationLimit is the acceptance budget for making a ban effective on
	// every reachable server. It is deliberately small enough to cover a
	// gateway retry and a login handshake.
	PropagationLimit = 100 * time.Millisecond

	// SyncOverheadLimit is the maximum allowed ratio between incremental sync
	// traffic and the full-state baseline used by the acceptance tests.
	SyncOverheadLimit = 1.10

	// FalsePositiveRateLimit is the maximum tolerated false-positive rate for
	// automatic bans. Reviews and manual bans are outside this automatic path.
	FalsePositiveRateLimit = 0.001

	// DefaultSyncInterval is the anti-entropy interval used by a started
	// Cluster. It bounds how quickly missed events are repaired after a link
	// recovers even when no new writes occur.
	DefaultSyncInterval = 20 * time.Millisecond

	// DefaultLinkLatency models one in-process network hop.
	DefaultLinkLatency = 250 * time.Microsecond
)

var (
	ErrEmptyNodeID     = errors.New("bansync: node ID is empty")
	ErrNodeExists      = errors.New("bansync: node already exists")
	ErrUnknownNode     = errors.New("bansync: unknown node")
	ErrEmptyPlayerID   = errors.New("bansync: player ID is empty")
	ErrInvalidAction   = errors.New("bansync: invalid action")
	ErrInvalidDuration = errors.New("bansync: ban duration must not be negative")
	ErrInvalidEvent    = errors.New("bansync: invalid event")
	ErrSyncGap         = errors.New("bansync: event sequence gap")
	ErrPropagation     = errors.New("bansync: ban did not reach every connected node")
)

// NodeID identifies one game server that owns a replica of the ban state.
type NodeID string

// PlayerID identifies a player across all servers.
type PlayerID string

// Action is the only mutation carried by the replicated log.
type Action uint8

const (
	ActionBan Action = iota + 1
	ActionUnban
)

func (a Action) String() string {
	switch a {
	case ActionBan:
		return "ban"
	case ActionUnban:
		return "unban"
	default:
		return "unknown"
	}
}

func (a Action) valid() bool {
	return a == ActionBan || a == ActionUnban
}

// EventID is globally unique because sequence numbers are monotonic per
// origin and node IDs are unique.
type EventID struct {
	Origin NodeID `json:"origin"`
	Seq    uint64 `json:"seq"`
}

func (id EventID) String() string {
	return fmt.Sprintf("%s:%d", id.Origin, id.Seq)
}

// SignalKind names one independent risk signal. Duplicate signals of the same
// kind are collapsed before confidence is calculated, so replaying the same
// report cannot manufacture corroboration.
type SignalKind string

const (
	SignalCheatSignature  SignalKind = "cheat_signature"
	SignalReplayMismatch  SignalKind = "replay_mismatch"
	SignalImpossibleInput SignalKind = "impossible_input"
	SignalClientTamper    SignalKind = "client_tamper"
	SignalBehaviorAnomaly SignalKind = "behavior_anomaly"
	SignalManualReport    SignalKind = "manual_report"
)

// Signal is one piece of evidence produced by an anti-cheat detector.
// Confidence is clamped into [0, 1].
type Signal struct {
	Kind       SignalKind `json:"kind"`
	Confidence float64    `json:"confidence"`
	Detail     string     `json:"detail,omitempty"`
	ObservedAt time.Time  `json:"observedAt,omitempty"`
}

func cloneSignals(signals []Signal) []Signal {
	if len(signals) == 0 {
		return nil
	}
	cloned := make([]Signal, len(signals))
	copy(cloned, signals)
	for i := range cloned {
		cloned[i].Confidence = clampConfidence(cloned[i].Confidence)
	}
	return cloned
}

func clampConfidence(confidence float64) float64 {
	switch {
	case math.IsNaN(confidence):
		return 0
	case confidence < 0:
		return 0
	case confidence > 1:
		return 1
	default:
		return confidence
	}
}

// Event is the replicated unit of state. Lamport is increased on every local
// write and on every observed remote event. Concurrent writes are ordered by
// the tuple (Lamport, Origin, Seq); this makes merges commutative, associative,
// and idempotent without a central lock.
type Event struct {
	ID        EventID   `json:"id"`
	Player    PlayerID  `json:"player"`
	Action    Action    `json:"action"`
	Reason    string    `json:"reason"`
	Evidence  []Signal  `json:"evidence,omitempty"`
	Lamport   uint64    `json:"lamport"`
	CreatedAt time.Time `json:"createdAt"`
	ExpiresAt time.Time `json:"expiresAt,omitempty"`
}

func (e Event) expiredAt(at time.Time) bool {
	return e.Action == ActionBan && !e.ExpiresAt.IsZero() && !at.Before(e.ExpiresAt)
}

func cloneEvent(e Event) Event {
	e.Evidence = cloneSignals(e.Evidence)
	return e
}

// compareEvents is the deterministic total order used to select the winning
// event for a player.
func compareEvents(a, b Event) int {
	if a.Lamport != b.Lamport {
		if a.Lamport < b.Lamport {
			return -1
		}
		return 1
	}
	if a.ID.Origin != b.ID.Origin {
		if a.ID.Origin < b.ID.Origin {
			return -1
		}
		return 1
	}
	if a.ID.Seq != b.ID.Seq {
		if a.ID.Seq < b.ID.Seq {
			return -1
		}
		return 1
	}
	return 0
}

// BanRecord is the materialized winning event for a banned player.
type BanRecord struct {
	EventID   EventID   `json:"eventId"`
	Player    PlayerID  `json:"player"`
	Reason    string    `json:"reason"`
	Evidence  []Signal  `json:"evidence,omitempty"`
	Lamport   uint64    `json:"lamport"`
	BannedAt  time.Time `json:"bannedAt"`
	ExpiresAt time.Time `json:"expiresAt,omitempty"`
	Origin    NodeID    `json:"origin"`
}

func recordFromEvent(e Event) BanRecord {
	return BanRecord{
		EventID:   e.ID,
		Player:    e.Player,
		Reason:    e.Reason,
		Evidence:  cloneSignals(e.Evidence),
		Lamport:   e.Lamport,
		BannedAt:  e.CreatedAt,
		ExpiresAt: e.ExpiresAt,
		Origin:    e.ID.Origin,
	}
}

// Admission is the login/gateway decision derived from local replicated state.
type Admission struct {
	Allowed bool      `json:"allowed"`
	Banned  bool      `json:"banned"`
	Record  BanRecord `json:"record,omitempty"`
	Reason  string    `json:"reason,omitempty"`
}

// VersionVector records how much of each origin's contiguous event stream a
// replica has applied. It is the cursor exchanged during anti-entropy.
type VersionVector map[NodeID]uint64

func (v VersionVector) Clone() VersionVector {
	clone := make(VersionVector, len(v))
	for origin, seq := range v {
		clone[origin] = seq
	}
	return clone
}

func (v VersionVector) Equal(other VersionVector) bool {
	if len(v) != len(other) {
		return false
	}
	for origin, seq := range v {
		if other[origin] != seq {
			return false
		}
	}
	return true
}

func (v VersionVector) Missing(id EventID) bool {
	return id.Seq > v[id.Origin]
}

// MergeResult describes how a batch of remote events was incorporated.
type MergeResult struct {
	Applied   int
	Duplicate int
	Buffered  int
}

// TrafficStats is cumulative wire traffic. BaselineBytes is the size of the
// full-state anti-entropy payload that the pre-fix implementation sent; using
// the same encoder for both sides keeps the comparison independent of JSON or
// protocol framing choices.
type TrafficStats struct {
	Syncs         int64
	Transfers     int64
	ActualBytes   int64
	BaselineBytes int64
}

func (t TrafficStats) OverheadRatio() float64 {
	if t.BaselineBytes <= 0 {
		if t.ActualBytes == 0 {
			return 1
		}
		return math.Inf(1)
	}
	return float64(t.ActualBytes) / float64(t.BaselineBytes)
}

// SyncReport describes one anti-entropy run.
type SyncReport struct {
	Rounds        int
	Transfers     int
	Events        int
	ActualBytes   int64
	BaselineBytes int64
	Duration      time.Duration
}

func (r SyncReport) OverheadRatio() float64 {
	return TrafficStats{
		ActualBytes:   r.ActualBytes,
		BaselineBytes: r.BaselineBytes,
	}.OverheadRatio()
}

// BanResult describes a write and its immediate propagation.
type BanResult struct {
	Event       Event
	Reached     []NodeID
	Unreachable []NodeID
	Elapsed     time.Duration
	Traffic     TrafficStats
}

// AllReached reports whether every node in the cluster applied the event.
func (r BanResult) AllReached(totalNodes int) bool {
	return len(r.Reached) == totalNodes && len(r.Unreachable) == 0
}

// RiskDecision is the outcome of applying the auto-ban confidence policy.
type RiskDecision string

const (
	RiskAllow  RiskDecision = "allow"
	RiskReview RiskDecision = "manual_review"
	RiskBan    RiskDecision = "auto_ban"
)

// RiskPolicy controls when weak detectors are allowed to issue a ban.
type RiskPolicy struct {
	// MinConfidence is the combined confidence required for an automatic ban.
	MinConfidence float64 `json:"minConfidence"`
	// MinIndependentSignals is the number of distinct signal kinds required.
	MinIndependentSignals int `json:"minIndependentSignals"`
	// ReviewConfidence sends a case to human review instead of allowing it.
	ReviewConfidence float64 `json:"reviewConfidence"`
	// MaxFalsePositiveRate is the acceptance threshold used by evaluation.
	MaxFalsePositiveRate float64 `json:"maxFalsePositiveRate"`
}

func DefaultRiskPolicy() RiskPolicy {
	return RiskPolicy{
		MinConfidence:         0.995,
		MinIndependentSignals: 3,
		ReviewConfidence:      0.80,
		MaxFalsePositiveRate:  FalsePositiveRateLimit,
	}
}

func (p RiskPolicy) normalized() RiskPolicy {
	defaults := DefaultRiskPolicy()
	if p.MinConfidence <= 0 || p.MinConfidence > 1 || math.IsNaN(p.MinConfidence) {
		p.MinConfidence = defaults.MinConfidence
	}
	if p.MinIndependentSignals <= 0 {
		p.MinIndependentSignals = defaults.MinIndependentSignals
	}
	if p.ReviewConfidence <= 0 || p.ReviewConfidence > 1 || math.IsNaN(p.ReviewConfidence) {
		p.ReviewConfidence = defaults.ReviewConfidence
	}
	if p.MaxFalsePositiveRate <= 0 || p.MaxFalsePositiveRate > 1 || math.IsNaN(p.MaxFalsePositiveRate) {
		p.MaxFalsePositiveRate = defaults.MaxFalsePositiveRate
	}
	return p
}

// Assessment is the auditable result of combining risk signals.
type Assessment struct {
	Decision           RiskDecision           `json:"decision"`
	Confidence         float64                `json:"confidence"`
	IndependentSignals int                    `json:"independentSignals"`
	Contributions      map[SignalKind]float64 `json:"contributions,omitempty"`
	RequiredConfidence float64                `json:"requiredConfidence"`
	RequiredSignals    int                    `json:"requiredSignals"`
	Reasons            []string               `json:"reasons,omitempty"`
}

// RiskEvaluation measures an automatic-ban policy on labeled samples. A sample
// is a set of detector signals for one player.
type RiskEvaluation struct {
	BenignSamples      int     `json:"benignSamples"`
	MaliciousSamples   int     `json:"maliciousSamples"`
	FalsePositives     int     `json:"falsePositives"`
	TruePositives      int     `json:"truePositives"`
	FalseNegatives     int     `json:"falseNegatives"`
	FalsePositiveRate  float64 `json:"falsePositiveRate"`
	FalseDiscoveryRate float64 `json:"falseDiscoveryRate"`
	DetectionRate      float64 `json:"detectionRate"`
	Limit              float64 `json:"limit"`
	Pass               bool    `json:"pass"`
}

// Percentile returns the nearest-rank percentile. It is used by acceptance
// simulations and diagnostics.
func Percentile(values []time.Duration, percentile float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	if percentile <= 0 {
		percentile = 0
	}
	if percentile > 1 {
		percentile = 1
	}
	sorted := append([]time.Duration(nil), values...)
	slices.Sort(sorted)
	rank := int(math.Ceil(percentile*float64(len(sorted)))) - 1
	if rank < 0 {
		rank = 0
	}
	if rank >= len(sorted) {
		rank = len(sorted) - 1
	}
	return sorted[rank]
}

func sortedNodeIDs(set map[NodeID]struct{}) []NodeID {
	ids := make([]NodeID, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
