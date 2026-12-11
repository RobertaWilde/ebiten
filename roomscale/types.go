package roomscale

import "time"

type PlayerID string
type RoomID string
type InstanceID string
type MigrationID string

type Phase string

const (
	PhaseMatching  Phase = "matching"
	PhaseWaiting   Phase = "waiting"
	PhaseActive    Phase = "active"
	PhasePlaying   Phase = "playing"
	PhaseMigrating Phase = "migrating"
	PhaseMigrated  Phase = "migrated"
	PhaseClosed    Phase = "closed"
)

// MigrationP99Limit is the acceptance threshold from the scaling task:
// a single room handoff must stay within 200 ms at the P99 percentile.
const MigrationP99Limit = 200 * time.Millisecond

// Player is the routable membership record carried by a room snapshot.
type Player struct {
	ID        PlayerID `json:"id"`
	Session   uint64   `json:"session"`
	Connected bool     `json:"connected"`
}

// Command is an idempotent state mutation. Command.ID must be stable across
// client and gateway retries.
type Command struct {
	ID       string
	RoomID   RoomID
	PlayerID PlayerID
	Seq      uint64
	Delta    int64
}

// GameState is the minimal mutable game state used by the reference model.
type GameState struct {
	Counter int64              `json:"counter"`
	Scores  map[PlayerID]int64 `json:"scores,omitempty"`
	Log     []string           `json:"log,omitempty"`
}

func (state GameState) Clone() GameState {
	clone := state
	if state.Scores != nil {
		clone.Scores = make(map[PlayerID]int64, len(state.Scores))
		for playerID, score := range state.Scores {
			clone.Scores[playerID] = score
		}
	}
	if state.Log != nil {
		clone.Log = append([]string(nil), state.Log...)
	}
	return clone
}

type snapshotData struct {
	RoomID   RoomID    `json:"room_id"`
	Epoch    uint64    `json:"epoch"`
	Revision uint64    `json:"revision"`
	Phase    Phase     `json:"phase"`
	Players  []Player  `json:"players"`
	Applied  []string  `json:"applied_command_ids"`
	Game     GameState `json:"game"`
}

// Snapshot is a consistent, checksummed migration checkpoint.
type Snapshot struct {
	snapshotData
	MigrationID MigrationID
	Checksum    uint64
	Payload     []byte
	CreatedAt   time.Time
}

// Placement is the single routing record for a room.
type Placement struct {
	RoomID      RoomID
	InstanceID  InstanceID
	Epoch       uint64
	Revision    uint64
	MigrationID MigrationID
}

// MigrationRecord is the measured result of one room handoff.
type MigrationRecord struct {
	ID     MigrationID
	RoomID RoomID
	Source InstanceID
	Target InstanceID
	// PhaseAtStart is the business phase the room was in when the checkpoint
	// was frozen. A scale-in drain must never migrate a PhasePlaying room, so
	// records with PhaseAtStart == PhasePlaying are evidence of a violation.
	PhaseAtStart  Phase
	Epoch         uint64
	Revision      uint64
	SnapshotBytes int
	Duration      time.Duration
	StartedAt     time.Time
}

// RoomInfo is a race-free read model for tests and operations tooling.
type RoomInfo struct {
	RoomID          RoomID
	Owner           InstanceID
	Epoch           uint64
	Revision        uint64
	Phase           Phase
	Counter         int64
	AppliedCommands int
	Players         int
}

// MetricsSnapshot contains monotonic migration counters.
type MetricsSnapshot struct {
	TotalMigrations  int64
	FailedMigrations int64
	ActiveMigrations int64
	CommandsAccepted int64
}
