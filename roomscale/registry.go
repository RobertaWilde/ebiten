package roomscale

import (
	"fmt"
	"sync"
)

// Registry is the authoritative routing table. In production it maps to a
// durable store such as etcd, Consul, or a database row with a version column.
type Registry struct {
	mu         sync.RWMutex
	placements map[RoomID]Placement
}

func NewRegistry() *Registry {
	return &Registry{placements: make(map[RoomID]Placement)}
}

func (registry *Registry) Put(placement Placement) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	registry.placements[placement.RoomID] = placement
}

func (registry *Registry) Get(roomID RoomID) (Placement, bool) {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	placement, ok := registry.placements[roomID]
	return placement, ok
}

func (registry *Registry) Snapshot() map[RoomID]Placement {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	placements := make(map[RoomID]Placement, len(registry.placements))
	for roomID, placement := range registry.placements {
		placements[roomID] = placement
	}
	return placements
}

// CAS commits a handoff only when the caller still holds the expected epoch.
func (registry *Registry) CAS(expected, next Placement) error {
	registry.mu.Lock()
	defer registry.mu.Unlock()

	current, ok := registry.placements[expected.RoomID]
	if !ok {
		return fmt.Errorf("%w: room=%s", ErrRoomNotFound, expected.RoomID)
	}
	if current != expected {
		return fmt.Errorf("%w: room=%s expected_epoch=%d current_epoch=%d",
			ErrPlacementConflict, expected.RoomID, expected.Epoch, current.Epoch)
	}
	registry.placements[next.RoomID] = next
	return nil
}
