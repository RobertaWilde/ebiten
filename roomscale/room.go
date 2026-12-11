package roomscale

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
	"time"
)

// Room is the authoritative aggregate for one room on one instance.
//
// The room mutex serializes state mutations and checkpoint capture. The
// cluster-level migration lock serializes handoffs for the same room; it is
// never held while waiting on another room.
type Room struct {
	mu sync.RWMutex

	id           RoomID
	owner        InstanceID
	epoch        uint64
	revision     uint64
	phase        Phase
	priorPhase   Phase
	migrationID  MigrationID
	forwardTo    InstanceID
	forwardEpoch uint64

	players map[PlayerID]*Player
	applied map[string]struct{}
	game    GameState
}

func NewRoom(id RoomID, owner InstanceID, playerIDs ...PlayerID) *Room {
	room := &Room{
		id:      id,
		owner:   owner,
		epoch:   1,
		phase:   PhaseActive,
		players: make(map[PlayerID]*Player, len(playerIDs)),
		applied: make(map[string]struct{}),
		game: GameState{
			Scores: make(map[PlayerID]int64, len(playerIDs)),
		},
	}
	for _, playerID := range playerIDs {
		if playerID == "" {
			continue
		}
		room.players[playerID] = &Player{
			ID:        playerID,
			Session:   1,
			Connected: true,
		}
		room.game.Scores[playerID] = 0
	}
	return room
}

func NewRoomFromSnapshot(owner InstanceID, snapshot Snapshot) (*Room, error) {
	room := &Room{
		id:          snapshot.RoomID,
		owner:       owner,
		epoch:       snapshot.Epoch,
		revision:    snapshot.Revision,
		phase:       PhaseMigrating,
		priorPhase:  snapshot.Phase,
		migrationID: snapshot.MigrationID,
		players:     make(map[PlayerID]*Player),
		applied:     make(map[string]struct{}),
		game:        GameState{Scores: make(map[PlayerID]int64)},
	}
	if err := room.restoreLocked(snapshot); err != nil {
		return nil, err
	}
	room.phase = PhaseMigrating
	room.priorPhase = snapshot.Phase
	room.migrationID = snapshot.MigrationID
	return room, nil
}

func (room *Room) ID() RoomID {
	room.mu.RLock()
	defer room.mu.RUnlock()
	return room.id
}

func (room *Room) MigrationID() MigrationID {
	room.mu.RLock()
	defer room.mu.RUnlock()
	return room.migrationID
}

func (room *Room) Info() RoomInfo {
	room.mu.RLock()
	defer room.mu.RUnlock()
	return RoomInfo{
		RoomID:          room.id,
		Owner:           room.owner,
		Epoch:           room.epoch,
		Revision:        room.revision,
		Phase:           room.phase,
		Counter:         room.game.Counter,
		AppliedCommands: len(room.applied),
		Players:         len(room.players),
	}
}

// Apply executes an idempotent command. Duplicate command IDs are accepted and
// do not change state again.
func (room *Room) Apply(command Command) error {
	room.mu.Lock()
	defer room.mu.Unlock()

	switch room.phase {
	case PhaseClosed:
		return fmt.Errorf("%w: %s", ErrRoomClosed, room.id)
	case PhaseMigrating:
		return fmt.Errorf("%w: %s", ErrMigrating, room.id)
	case PhaseMigrated:
		return fmt.Errorf("%w: %s -> %s", ErrRoomMigrated, room.id, room.forwardTo)
	}

	if _, ok := room.players[command.PlayerID]; !ok {
		return fmt.Errorf("%w: room=%s player=%s", ErrPlayerNotInRoom, room.id, command.PlayerID)
	}
	if command.ID == "" {
		return ErrMissingCommandID
	}
	if _, duplicate := room.applied[command.ID]; duplicate {
		return nil
	}

	room.applied[command.ID] = struct{}{}
	room.game.Counter += command.Delta
	if room.game.Scores == nil {
		room.game.Scores = make(map[PlayerID]int64)
	}
	room.game.Scores[command.PlayerID] += command.Delta
	room.game.Log = append(room.game.Log, command.ID)
	room.revision++
	return nil
}

// BeginMigration freezes mutation and captures one consistent checkpoint.
func (room *Room) BeginMigration(migrationID MigrationID) (Snapshot, error) {
	room.mu.Lock()
	defer room.mu.Unlock()

	if room.phase == PhaseClosed {
		return Snapshot{}, fmt.Errorf("%w: %s", ErrRoomClosed, room.id)
	}
	if room.migrationID != "" && room.migrationID != migrationID {
		return Snapshot{}, fmt.Errorf("%w: room=%s current=%s requested=%s",
			ErrMigrationInProgress, room.id, room.migrationID, migrationID)
	}

	room.priorPhase = room.phase
	room.phase = PhaseMigrating
	room.migrationID = migrationID
	return room.snapshotLocked(migrationID), nil
}

// RollbackMigration restores the pre-migration phase when a handoff fails
// before the routing record is committed.
func (room *Room) RollbackMigration(migrationID MigrationID) {
	room.mu.Lock()
	defer room.mu.Unlock()
	if room.migrationID == migrationID {
		room.phase = room.priorPhase
		room.migrationID = ""
	}
}

// Activate makes the destination checkpoint the live room at the new fencing
// epoch.
func (room *Room) Activate(migrationID MigrationID, epoch uint64) error {
	room.mu.Lock()
	defer room.mu.Unlock()
	if room.migrationID != migrationID {
		return fmt.Errorf("%w: room=%s expected=%s actual=%s",
			ErrMigrationMismatch, room.id, migrationID, room.migrationID)
	}
	room.epoch = epoch
	room.phase = room.priorPhase
	if room.phase == "" {
		room.phase = PhaseActive
	}
	room.migrationID = ""
	return nil
}

// MarkMigrated turns the source copy into a fenced tombstone after the
// registry has switched traffic to the destination.
func (room *Room) MarkMigrated(migrationID MigrationID, target InstanceID, epoch uint64) error {
	room.mu.Lock()
	defer room.mu.Unlock()
	if room.migrationID != migrationID {
		return fmt.Errorf("%w: room=%s expected=%s actual=%s",
			ErrMigrationMismatch, room.id, migrationID, room.migrationID)
	}
	room.phase = PhaseMigrated
	room.migrationID = ""
	room.forwardTo = target
	room.forwardEpoch = epoch
	return nil
}

func (room *Room) HasPlayer(playerID PlayerID) bool {
	room.mu.RLock()
	defer room.mu.RUnlock()
	_, ok := room.players[playerID]
	return ok
}

// Phase returns the current lifecycle phase of the room.
func (room *Room) Phase() Phase {
	room.mu.RLock()
	defer room.mu.RUnlock()
	return room.phase
}

// BeginGame moves a formed room into the in-progress match phase. Game
// commands keep being accepted while the room is playing.
func (room *Room) BeginGame() error {
	room.mu.Lock()
	defer room.mu.Unlock()
	switch room.phase {
	case PhasePlaying:
		return nil
	case PhaseClosed:
		return fmt.Errorf("%w: %s", ErrRoomClosed, room.id)
	case PhaseMigrating:
		return fmt.Errorf("%w: %s", ErrMigrating, room.id)
	case PhaseMigrated:
		return fmt.Errorf("%w: %s -> %s", ErrRoomMigrated, room.id, room.forwardTo)
	default:
		room.phase = PhasePlaying
		return nil
	}
}

// EndGame leaves the in-progress match phase and returns the room to the
// formed/active state so a drain may migrate it safely afterwards.
func (room *Room) EndGame() error {
	room.mu.Lock()
	defer room.mu.Unlock()
	if room.phase == PhasePlaying {
		room.phase = PhaseActive
	}
	return nil
}

// Close marks the room as permanently closed. Closed rooms are skipped by
// drain and audit logic.
func (room *Room) Close() error {
	room.mu.Lock()
	defer room.mu.Unlock()
	switch room.phase {
	case PhaseClosed:
		return nil
	case PhaseMigrating:
		return fmt.Errorf("%w: %s", ErrMigrating, room.id)
	default:
		room.phase = PhaseClosed
		room.migrationID = ""
		return nil
	}
}

func (room *Room) snapshotLocked(migrationID MigrationID) Snapshot {
	data := snapshotData{
		RoomID:   room.id,
		Epoch:    room.epoch,
		Revision: room.revision,
		Phase:    room.priorPhase,
		Players:  make([]Player, 0, len(room.players)),
		Applied:  make([]string, 0, len(room.applied)),
		Game:     room.game.Clone(),
	}
	for _, player := range room.players {
		data.Players = append(data.Players, *player)
	}
	sort.Slice(data.Players, func(i, j int) bool {
		return data.Players[i].ID < data.Players[j].ID
	})
	for commandID := range room.applied {
		data.Applied = append(data.Applied, commandID)
	}
	sort.Strings(data.Applied)

	payload, err := json.Marshal(data)
	if err != nil {
		panic(fmt.Sprintf("roomscale: cannot encode snapshot for %s: %v", room.id, err))
	}
	hash := fnv.New64a()
	_, _ = hash.Write(payload)

	return Snapshot{
		snapshotData: data,
		MigrationID:  migrationID,
		Checksum:     hash.Sum64(),
		Payload:      payload,
		CreatedAt:    time.Now(),
	}
}

func (room *Room) restoreLocked(snapshot Snapshot) error {
	if len(snapshot.Payload) == 0 {
		return fmt.Errorf("%w: empty payload for %s", ErrChecksum, snapshot.RoomID)
	}
	hash := fnv.New64a()
	_, _ = hash.Write(snapshot.Payload)
	if hash.Sum64() != snapshot.Checksum {
		return fmt.Errorf("%w: room=%s", ErrChecksum, snapshot.RoomID)
	}

	var data snapshotData
	if err := json.Unmarshal(snapshot.Payload, &data); err != nil {
		return fmt.Errorf("roomscale: decode snapshot for %s: %w", snapshot.RoomID, err)
	}

	room.id = data.RoomID
	room.epoch = data.Epoch
	room.revision = data.Revision
	room.priorPhase = data.Phase
	room.players = make(map[PlayerID]*Player, len(data.Players))
	for _, player := range data.Players {
		playerCopy := player
		room.players[playerCopy.ID] = &playerCopy
	}
	room.applied = make(map[string]struct{}, len(data.Applied))
	for _, commandID := range data.Applied {
		room.applied[commandID] = struct{}{}
	}
	room.game = data.Game.Clone()
	if room.game.Scores == nil {
		room.game.Scores = make(map[PlayerID]int64)
	}
	return nil
}
