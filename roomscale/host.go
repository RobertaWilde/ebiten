package roomscale

import (
	"fmt"
	"sync"
)

// Host is one game-server instance. It owns the room aggregates currently
// attached to that process.
type Host struct {
	mu       sync.RWMutex
	id       InstanceID
	capacity int
	draining bool
	rooms    map[RoomID]*Room
}

func NewHost(id InstanceID, capacity int) *Host {
	if capacity <= 0 {
		capacity = 1024
	}
	return &Host{
		id:       id,
		capacity: capacity,
		rooms:    make(map[RoomID]*Room),
	}
}

func (host *Host) ID() InstanceID {
	return host.id
}

func (host *Host) Capacity() int {
	host.mu.RLock()
	defer host.mu.RUnlock()
	return host.capacity
}

func (host *Host) SetDraining(draining bool) {
	host.mu.Lock()
	defer host.mu.Unlock()
	host.draining = draining
}

func (host *Host) Draining() bool {
	host.mu.RLock()
	defer host.mu.RUnlock()
	return host.draining
}

func (host *Host) AddRoom(room *Room) error {
	host.mu.Lock()
	defer host.mu.Unlock()
	roomID := room.ID()
	if _, exists := host.rooms[roomID]; exists {
		return fmt.Errorf("%w: instance=%s room=%s", ErrRoomExists, host.id, roomID)
	}
	host.rooms[roomID] = room
	return nil
}

func (host *Host) Room(roomID RoomID) (*Room, bool) {
	host.mu.RLock()
	defer host.mu.RUnlock()
	room, ok := host.rooms[roomID]
	return room, ok
}

func (host *Host) RemoveRoom(roomID RoomID) {
	host.mu.Lock()
	defer host.mu.Unlock()
	delete(host.rooms, roomID)
}

func (host *Host) Rooms() []*Room {
	host.mu.RLock()
	defer host.mu.RUnlock()
	rooms := make([]*Room, 0, len(host.rooms))
	for _, room := range host.rooms {
		rooms = append(rooms, room)
	}
	return rooms
}

func (host *Host) RoomsSnapshot() map[RoomID]*Room {
	host.mu.RLock()
	defer host.mu.RUnlock()
	rooms := make(map[RoomID]*Room, len(host.rooms))
	for roomID, room := range host.rooms {
		rooms[roomID] = room
	}
	return rooms
}

func (host *Host) RoomCount() int {
	host.mu.RLock()
	defer host.mu.RUnlock()
	return len(host.rooms)
}

func (host *Host) ClearRooms() {
	host.mu.Lock()
	defer host.mu.Unlock()
	host.rooms = make(map[RoomID]*Room)
}

// PrepareMigration stores a checkpoint on the destination before the routing
// switch. It is idempotent for the same migration identity.
func (host *Host) PrepareMigration(migrationID MigrationID, snapshot Snapshot) error {
	host.mu.Lock()
	defer host.mu.Unlock()

	if existing, ok := host.rooms[snapshot.RoomID]; ok {
		if existing.MigrationID() == migrationID {
			return existing.restoreLocked(snapshot)
		}
		return fmt.Errorf("%w: instance=%s room=%s", ErrRoomExists, host.id, snapshot.RoomID)
	}

	room, err := NewRoomFromSnapshot(host.id, snapshot)
	if err != nil {
		return err
	}
	host.rooms[snapshot.RoomID] = room
	return nil
}

func (host *Host) ActivateMigration(roomID RoomID, migrationID MigrationID, epoch uint64) error {
	room, ok := host.Room(roomID)
	if !ok {
		return fmt.Errorf("%w: instance=%s room=%s", ErrRoomNotFound, host.id, roomID)
	}
	return room.Activate(migrationID, epoch)
}

// DiscardMigration removes a staged or activated destination copy when a
// handoff fails before the routing CAS commits. It only removes the copy
// owned by the given migration identity.
func (host *Host) DiscardMigration(roomID RoomID, migrationID MigrationID) {
	host.mu.Lock()
	defer host.mu.Unlock()
	room, ok := host.rooms[roomID]
	if !ok {
		return
	}
	if room.MigrationID() == migrationID {
		delete(host.rooms, roomID)
	}
}
