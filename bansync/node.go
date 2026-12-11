package bansync

import (
	"slices"
	"sync"
	"time"
)

const maxPendingEventsPerOrigin = 4096

// NodeConfig configures one replica. The clock is injectable so expiry and
// propagation tests are deterministic.
type NodeConfig struct {
	Now func() time.Time
}

// Node is one server's replicated ban store. It is safe for concurrent use.
//
// The node keeps an append-only event log and a materialized winner per
// player. Merging an event is idempotent and gap-aware: an event that arrives
// before its predecessor is buffered until the missing sequence numbers arrive.
type Node struct {
	id  NodeID
	now func() time.Time

	mu      sync.RWMutex
	lamport uint64
	seq     uint64
	events  []Event
	byID    map[EventID]struct{}
	version VersionVector
	pending map[NodeID]map[uint64]Event
	state   map[PlayerID]Event
	seenAt  map[EventID]time.Time
}

func NewNode(id NodeID, cfg NodeConfig) (*Node, error) {
	if id == "" {
		return nil, ErrEmptyNodeID
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Node{
		id:      id,
		now:     now,
		byID:    make(map[EventID]struct{}),
		version: make(VersionVector),
		pending: make(map[NodeID]map[uint64]Event),
		state:   make(map[PlayerID]Event),
		seenAt:  make(map[EventID]time.Time),
	}, nil
}

func (n *Node) ID() NodeID {
	return n.id
}

// Ban creates a permanent ban. Use BanFor for a timed punishment.
func (n *Node) Ban(player PlayerID, reason string, evidence []Signal) (Event, error) {
	return n.BanFor(player, reason, 0, evidence)
}

// BanFor creates a ban. A zero duration means permanent.
func (n *Node) BanFor(player PlayerID, reason string, duration time.Duration, evidence []Signal) (Event, error) {
	if duration < 0 {
		return Event{}, ErrInvalidDuration
	}
	return n.write(ActionBan, player, reason, duration, evidence)
}

// Unban creates a revocation. Replaying an unban is harmless.
func (n *Node) Unban(player PlayerID, reason string) (Event, error) {
	return n.write(ActionUnban, player, reason, 0, nil)
}

func (n *Node) write(action Action, player PlayerID, reason string, duration time.Duration, evidence []Signal) (Event, error) {
	if player == "" {
		return Event{}, ErrEmptyPlayerID
	}
	if !action.valid() {
		return Event{}, ErrInvalidAction
	}

	createdAt := n.now()
	n.mu.Lock()
	defer n.mu.Unlock()

	n.lamport++
	n.seq++
	event := Event{
		ID:        EventID{Origin: n.id, Seq: n.seq},
		Player:    player,
		Action:    action,
		Reason:    reason,
		Evidence:  cloneSignals(evidence),
		Lamport:   n.lamport,
		CreatedAt: createdAt,
	}
	if action == ActionBan && duration > 0 {
		event.ExpiresAt = createdAt.Add(duration)
	}
	if _, _, err := n.insertLocked(event, createdAt); err != nil {
		// Local sequence allocation is protected by mu and cannot fail under
		// normal operation. Keep the clock consistent if it does.
		n.lamport--
		n.seq--
		return Event{}, err
	}
	return cloneEvent(event), nil
}

// CurrentEvent returns the winning event, including an unban or an expired ban.
func (n *Node) CurrentEvent(player PlayerID) (Event, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	event, ok := n.state[player]
	if !ok {
		return Event{}, false
	}
	return cloneEvent(event), true
}

// IsBanned reports whether player is banned at the node's current clock.
func (n *Node) IsBanned(player PlayerID) (BanRecord, bool) {
	return n.IsBannedAt(player, n.now())
}

// IsBannedAt is IsBanned with an explicit evaluation time.
func (n *Node) IsBannedAt(player PlayerID, at time.Time) (BanRecord, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	event, ok := n.state[player]
	if !ok || event.Action != ActionBan || event.expiredAt(at) {
		return BanRecord{}, false
	}
	return recordFromEvent(cloneEvent(event)), true
}

// Authorize is the admission decision used by login and cross-server transfer.
func (n *Node) Authorize(player PlayerID) Admission {
	record, banned := n.IsBanned(player)
	if banned {
		return Admission{
			Allowed: false,
			Banned:  true,
			Record:  record,
			Reason:  "player is banned",
		}
	}
	return Admission{Allowed: true}
}

// ActiveBans returns a stable copy of all currently effective bans.
func (n *Node) ActiveBans() []BanRecord {
	at := n.now()
	n.mu.RLock()
	defer n.mu.RUnlock()
	records := make([]BanRecord, 0, len(n.state))
	for _, event := range n.state {
		if event.Action != ActionBan || event.expiredAt(at) {
			continue
		}
		records = append(records, recordFromEvent(cloneEvent(event)))
	}
	slices.SortFunc(records, func(a, b BanRecord) int {
		if a.Player < b.Player {
			return -1
		}
		if a.Player > b.Player {
			return 1
		}
		return 0
	})
	return records
}

// Version returns a copy of the node's contiguous-stream cursor.
func (n *Node) Version() VersionVector {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.version.Clone()
}

// Events returns all applied events in deterministic origin/sequence order.
func (n *Node) Events() []Event {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return cloneEventsSorted(n.events)
}

// EventsSince returns the contiguous events missing from remote.
func (n *Node) EventsSince(remote VersionVector) []Event {
	n.mu.RLock()
	defer n.mu.RUnlock()
	missing := make([]Event, 0)
	for _, event := range n.events {
		if event.ID.Seq > remote[event.ID.Origin] {
			missing = append(missing, cloneEvent(event))
		}
	}
	sortEventsByStream(missing)
	return missing
}

// HasEvent reports whether the event has been contiguously applied.
func (n *Node) HasEvent(id EventID) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	_, ok := n.byID[id]
	return ok
}

// SeenAt reports when the event was first applied locally.
func (n *Node) SeenAt(id EventID) (time.Time, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	at, ok := n.seenAt[id]
	return at, ok
}

// Merge incorporates remote events. Events may arrive out of order; gaps are
// buffered and released when the predecessor arrives. Multiple copies of the
// same event are ignored.
func (n *Node) Merge(events []Event) (MergeResult, error) {
	now := n.now()
	n.mu.Lock()
	defer n.mu.Unlock()

	var result MergeResult
	for _, event := range events {
		status, applied, err := n.insertLocked(cloneEvent(event), now)
		if err != nil {
			return result, err
		}
		result.Applied += applied
		switch status {
		case eventDuplicate:
			result.Duplicate++
		case eventBuffered:
			result.Buffered++
		}
	}
	return result, nil
}

type eventStatus uint8

const (
	eventApplied eventStatus = iota + 1
	eventDuplicate
	eventBuffered
)

func (n *Node) insertLocked(event Event, observedAt time.Time) (eventStatus, int, error) {
	if event.ID.Origin == "" || event.ID.Seq == 0 || event.Player == "" || !event.Action.valid() {
		return 0, 0, ErrInvalidEvent
	}
	if event.Lamport > n.lamport {
		n.lamport = event.Lamport
	}
	if event.ID.Origin == n.id && event.ID.Seq > n.seq {
		return 0, 0, ErrInvalidEvent
	}
	if _, ok := n.byID[event.ID]; ok {
		return eventDuplicate, 0, nil
	}
	if event.ID.Seq <= n.version[event.ID.Origin] {
		return eventDuplicate, 0, nil
	}

	expected := n.version[event.ID.Origin] + 1
	if event.ID.Seq != expected {
		if n.pending[event.ID.Origin] == nil {
			n.pending[event.ID.Origin] = make(map[uint64]Event)
		}
		if _, ok := n.pending[event.ID.Origin][event.ID.Seq]; ok {
			return eventDuplicate, 0, nil
		}
		if len(n.pending[event.ID.Origin]) >= maxPendingEventsPerOrigin {
			return 0, 0, ErrSyncGap
		}
		n.pending[event.ID.Origin][event.ID.Seq] = cloneEvent(event)
		return eventBuffered, 0, nil
	}

	applied := n.applyLocked(event, observedAt)
	return eventApplied, applied, nil
}

func (n *Node) applyLocked(event Event, observedAt time.Time) int {
	applied := 0
	origin := event.ID.Origin
	for {
		if event.ID.Seq != n.version[origin]+1 {
			break
		}
		n.events = append(n.events, cloneEvent(event))
		n.byID[event.ID] = struct{}{}
		n.version[origin] = event.ID.Seq
		n.seenAt[event.ID] = observedAt
		if current, ok := n.state[event.Player]; !ok || compareEvents(event, current) > 0 {
			n.state[event.Player] = cloneEvent(event)
		}
		applied++

		next, ok := n.pending[origin][event.ID.Seq+1]
		if !ok {
			break
		}
		delete(n.pending[origin], event.ID.Seq+1)
		event = next
	}
	if len(n.pending[origin]) == 0 {
		delete(n.pending, origin)
	}
	return applied
}

func cloneEventsSorted(events []Event) []Event {
	cloned := make([]Event, len(events))
	for i, event := range events {
		cloned[i] = cloneEvent(event)
	}
	sortEventsByStream(cloned)
	return cloned
}

func sortEventsByStream(events []Event) {
	slices.SortFunc(events, func(a, b Event) int {
		if a.ID.Origin < b.ID.Origin {
			return -1
		}
		if a.ID.Origin > b.ID.Origin {
			return 1
		}
		if a.ID.Seq < b.ID.Seq {
			return -1
		}
		if a.ID.Seq > b.ID.Seq {
			return 1
		}
		return 0
	})
}
