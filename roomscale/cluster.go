package roomscale

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Config controls the reference cluster's migration and retry behavior.
type Config struct {
	MigrationConcurrency int
	MigrationTimeout     time.Duration
	RetryInterval        time.Duration
	MaxSubmitAttempts    int
}

func DefaultConfig() Config {
	return Config{
		MigrationConcurrency: runtime.GOMAXPROCS(0),
		MigrationTimeout:     200 * time.Millisecond,
		RetryInterval:        time.Millisecond,
		MaxSubmitAttempts:    1000,
	}
}

// Cluster is the executable model of a small game-server fleet.
type Cluster struct {
	config   Config
	registry *Registry
	metrics  *Metrics

	hostMu sync.RWMutex
	hosts  map[InstanceID]*Host

	createMu  sync.Mutex
	roomLocks sync.Map
	sequence  atomic.Uint64

	historyMu sync.Mutex
	history   []MigrationRecord
	faults    *migrationFaults
}

func NewCluster(config Config) *Cluster {
	if config.MigrationConcurrency <= 0 {
		config.MigrationConcurrency = runtime.GOMAXPROCS(0)
		if config.MigrationConcurrency < 1 {
			config.MigrationConcurrency = 1
		}
	}
	if config.MigrationTimeout <= 0 {
		config.MigrationTimeout = 200 * time.Millisecond
	}
	if config.RetryInterval <= 0 {
		config.RetryInterval = time.Millisecond
	}
	if config.MaxSubmitAttempts <= 0 {
		config.MaxSubmitAttempts = 1000
	}
	return &Cluster{
		config:   config,
		registry: NewRegistry(),
		metrics:  &Metrics{},
		hosts:    make(map[InstanceID]*Host),
	}
}

func (cluster *Cluster) Registry() *Registry {
	return cluster.registry
}

func (cluster *Cluster) Metrics() MetricsSnapshot {
	return cluster.metrics.Snapshot()
}

// MigrationHistory returns a copy of every successfully committed migration
// record in completion order.
func (cluster *Cluster) MigrationHistory() []MigrationRecord {
	cluster.historyMu.Lock()
	defer cluster.historyMu.Unlock()
	records := make([]MigrationRecord, len(cluster.history))
	copy(records, cluster.history)
	return records
}

func (cluster *Cluster) appendHistory(record MigrationRecord) {
	cluster.historyMu.Lock()
	cluster.history = append(cluster.history, record)
	cluster.historyMu.Unlock()
}

// StartGame transitions the room currently routed to its owner into the
// in-progress match phase.
func (cluster *Cluster) StartGame(roomID RoomID) error {
	return cluster.withRoutedRoom(roomID, (*Room).BeginGame)
}

// EndGame returns a playing room to the formed/active phase.
func (cluster *Cluster) EndGame(roomID RoomID) error {
	return cluster.withRoutedRoom(roomID, (*Room).EndGame)
}

// CloseRoom permanently closes the room aggregate at its current owner.
func (cluster *Cluster) CloseRoom(roomID RoomID) error {
	return cluster.withRoutedRoom(roomID, (*Room).Close)
}

func (cluster *Cluster) withRoutedRoom(roomID RoomID, mutate func(*Room) error) error {
	placement, ok := cluster.registry.Get(roomID)
	if !ok {
		return fmt.Errorf("%w: %s", ErrRoomNotFound, roomID)
	}
	host, ok := cluster.Host(placement.InstanceID)
	if !ok {
		return fmt.Errorf("%w: %s", ErrInstanceNotFound, placement.InstanceID)
	}
	room, ok := host.Room(roomID)
	if !ok {
		return fmt.Errorf("%w: instance=%s room=%s", ErrRoomNotFound, placement.InstanceID, roomID)
	}
	return mutate(room)
}

func (cluster *Cluster) AddInstance(id InstanceID, capacity int) (*Host, error) {
	if id == "" {
		return nil, ErrInvalidSimulation
	}
	cluster.hostMu.Lock()
	defer cluster.hostMu.Unlock()
	if _, exists := cluster.hosts[id]; exists {
		return nil, fmt.Errorf("instance already exists: %s", id)
	}
	host := NewHost(id, capacity)
	cluster.hosts[id] = host
	return host, nil
}

func (cluster *Cluster) Host(id InstanceID) (*Host, bool) {
	cluster.hostMu.RLock()
	defer cluster.hostMu.RUnlock()
	host, ok := cluster.hosts[id]
	return host, ok
}

func (cluster *Cluster) roomMutex(roomID RoomID) *sync.Mutex {
	value, _ := cluster.roomLocks.LoadOrStore(roomID, &sync.Mutex{})
	return value.(*sync.Mutex)
}

func (cluster *Cluster) ChooseTarget(exclude InstanceID, roomID RoomID) (InstanceID, error) {
	cluster.hostMu.RLock()
	candidates := make([]*Host, 0, len(cluster.hosts))
	for _, host := range cluster.hosts {
		if host.ID() != exclude && !host.Draining() {
			candidates = append(candidates, host)
		}
	}
	cluster.hostMu.RUnlock()

	if len(candidates) == 0 {
		return "", fmt.Errorf("%w: room=%s exclude=%s", ErrNoAvailableInstance, roomID, exclude)
	}
	sort.Slice(candidates, func(i, j int) bool {
		leftCount := candidates[i].RoomCount()
		rightCount := candidates[j].RoomCount()
		if leftCount != rightCount {
			return leftCount < rightCount
		}
		return candidates[i].ID() < candidates[j].ID()
	})
	return candidates[0].ID(), nil
}

// CreateMatchedRoom commits a match and room placement as one critical
// section. Every matched player is inserted into the same Room aggregate and
// receives the same placement before the room is visible through routing.
func (cluster *Cluster) CreateMatchedRoom(roomID RoomID, players ...PlayerID) (*Room, Placement, error) {
	return cluster.CreateRoomOn(roomID, "", players...)
}

func (cluster *Cluster) CreateRoomOn(roomID RoomID, preferred InstanceID, players ...PlayerID) (*Room, Placement, error) {
	if roomID == "" || len(players) == 0 {
		return nil, Placement{}, ErrInvalidSimulation
	}

	cluster.createMu.Lock()
	defer cluster.createMu.Unlock()

	if _, exists := cluster.registry.Get(roomID); exists {
		return nil, Placement{}, fmt.Errorf("%w: room=%s", ErrRoomExists, roomID)
	}

	var host *Host
	if preferred != "" {
		var ok bool
		host, ok = cluster.Host(preferred)
		if !ok {
			return nil, Placement{}, fmt.Errorf("%w: %s", ErrInstanceNotFound, preferred)
		}
		if host.Draining() {
			return nil, Placement{}, fmt.Errorf("%w: instance=%s", ErrNoAvailableInstance, preferred)
		}
	} else {
		targetID, err := cluster.ChooseTarget("", roomID)
		if err != nil {
			return nil, Placement{}, err
		}
		host, _ = cluster.Host(targetID)
	}

	room := NewRoom(roomID, host.ID(), players...)
	if err := host.AddRoom(room); err != nil {
		return nil, Placement{}, err
	}
	placement := Placement{
		RoomID:     roomID,
		InstanceID: host.ID(),
		Epoch:      1,
	}
	cluster.registry.Put(placement)
	return room, placement, nil
}

// Submit routes an idempotent command through the current placement and retries
// the short migration/fence window.
func (cluster *Cluster) Submit(ctx context.Context, command Command) error {
	if command.ID == "" {
		return ErrMissingCommandID
	}
	if command.RoomID == "" {
		return ErrRoomNotFound
	}

	var lastErr error
	for attempt := 0; attempt < cluster.config.MaxSubmitAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		placement, ok := cluster.registry.Get(command.RoomID)
		if !ok {
			return fmt.Errorf("%w: %s", ErrRoomNotFound, command.RoomID)
		}
		host, ok := cluster.Host(placement.InstanceID)
		if !ok {
			lastErr = fmt.Errorf("%w: %s", ErrInstanceNotFound, placement.InstanceID)
			if err := waitContext(ctx, cluster.retryDelay(attempt)); err != nil {
				return err
			}
			continue
		}
		room, ok := host.Room(command.RoomID)
		if !ok {
			lastErr = fmt.Errorf("%w: instance=%s room=%s", ErrRoomNotFound, host.ID(), command.RoomID)
			if err := waitContext(ctx, cluster.retryDelay(attempt)); err != nil {
				return err
			}
			continue
		}

		err := room.Apply(command)
		if err == nil {
			cluster.metrics.CommandAccepted()
			return nil
		}
		if errors.Is(err, ErrRoomClosed) || errors.Is(err, ErrPlayerNotInRoom) || errors.Is(err, ErrMissingCommandID) {
			return err
		}
		lastErr = err
		if err := waitContext(ctx, cluster.retryDelay(attempt)); err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: room=%s last=%v", ErrSubmitRetryExhausted, command.RoomID, lastErr)
}

func (cluster *Cluster) retryDelay(attempt int) time.Duration {
	delay := cluster.config.RetryInterval * time.Duration(attempt%10+1)
	maxDelay := 10 * time.Millisecond
	if delay > maxDelay {
		return maxDelay
	}
	return delay
}

func waitContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// MigrateRoom performs one fenced checkpoint handoff.
//
// The measured Duration covers checkpoint capture, destination preparation,
// the registry CAS, and destination activation. It does not include caller
// scheduling outside this method.
func (cluster *Cluster) MigrateRoom(ctx context.Context, roomID RoomID, targetID InstanceID) (MigrationRecord, error) {
	startedAt := timeNow()
	if cluster.config.MigrationTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cluster.config.MigrationTimeout)
		defer cancel()
	}

	roomLock := cluster.roomMutex(roomID)
	roomLock.Lock()
	defer roomLock.Unlock()

	var err error
	current, ok := cluster.registry.Get(roomID)
	if !ok {
		return MigrationRecord{}, fmt.Errorf("%w: %s", ErrRoomNotFound, roomID)
	}
	source, ok := cluster.Host(current.InstanceID)
	if !ok {
		return MigrationRecord{}, fmt.Errorf("%w: %s", ErrInstanceNotFound, current.InstanceID)
	}
	if targetID == "" {
		targetID, err = cluster.ChooseTarget(current.InstanceID, roomID)
		if err != nil {
			return MigrationRecord{}, err
		}
	}
	target, ok := cluster.Host(targetID)
	if !ok {
		return MigrationRecord{}, fmt.Errorf("%w: %s", ErrInstanceNotFound, targetID)
	}
	if current.InstanceID == targetID {
		return MigrationRecord{}, fmt.Errorf("migration target must differ from source: room=%s instance=%s", roomID, targetID)
	}
	if target.Draining() {
		return MigrationRecord{}, fmt.Errorf("%w: target=%s", ErrNoAvailableInstance, targetID)
	}
	sourceRoom, ok := source.Room(roomID)
	if !ok {
		return MigrationRecord{}, fmt.Errorf("%w: instance=%s room=%s", ErrRoomNotFound, source.ID(), roomID)
	}

	migrationID := MigrationID(fmt.Sprintf("migration-%06d-%s", cluster.sequence.Add(1), roomID))
	cluster.metrics.MigrationStarted()
	committed := false
	defer func() {
		if !committed {
			cluster.metrics.MigrationFailed()
		}
	}()
	// Until the routing CAS commits, every failure is compensated: release the
	// source freeze barrier and discard the destination staging copy.
	defer func() {
		if !committed {
			sourceRoom.RollbackMigration(migrationID)
			target.DiscardMigration(roomID, migrationID)
		}
	}()

	if err := ctx.Err(); err != nil {
		return MigrationRecord{}, err
	}
	if err := cluster.faults.beforePrepare(ctx); err != nil {
		return MigrationRecord{}, err
	}

	snapshot, err := sourceRoom.BeginMigration(migrationID)
	if err != nil {
		return MigrationRecord{}, err
	}
	if err := target.PrepareMigration(migrationID, snapshot); err != nil {
		return MigrationRecord{}, err
	}
	if err := cluster.faults.beforeActivate(); err != nil {
		return MigrationRecord{}, err
	}

	nextEpoch := current.Epoch + 1
	nextPlacement := Placement{
		RoomID:      roomID,
		InstanceID:  targetID,
		Epoch:       nextEpoch,
		Revision:    snapshot.Revision,
		MigrationID: migrationID,
	}
	if err := target.ActivateMigration(roomID, migrationID, nextEpoch); err != nil {
		return MigrationRecord{}, err
	}
	if err := cluster.registry.CAS(current, nextPlacement); err != nil {
		return MigrationRecord{}, err
	}
	// The routing CAS is the linearization point: the handoff is committed.
	// Turn the source copy into a fenced tombstone best-effort; drain callers
	// remove the source host entry as soon as the handoff returns.
	_ = sourceRoom.MarkMigrated(migrationID, targetID, nextEpoch)

	record := MigrationRecord{
		ID:            migrationID,
		RoomID:        roomID,
		Source:        current.InstanceID,
		Target:        targetID,
		PhaseAtStart:  snapshot.Phase,
		Epoch:         nextEpoch,
		Revision:      snapshot.Revision,
		SnapshotBytes: len(snapshot.Payload),
		Duration:      time.Since(startedAt),
		StartedAt:     startedAt,
	}
	committed = true
	cluster.metrics.MigrationSucceeded()
	cluster.appendHistory(record)
	return record, nil
}

// DrainEvent describes a significant drain step for tests and operators.
type DrainEvent struct {
	Type     string
	Instance InstanceID
	Room     RoomID
	Phase    Phase
}

const (
	DrainEventWaitingForGame = "waiting_for_active_game"
	DrainEventMigrated       = "room_migrated"
)

// DrainOptions controls bounded concurrent handoff for one instance.
type DrainOptions struct {
	Concurrency int
	// ProtectActiveGames leaves PhasePlaying rooms on the draining instance
	// until their match ends instead of migrating them mid-game.
	ProtectActiveGames bool
	// GamePollInterval is how often the drain re-checks active games.
	GamePollInterval time.Duration
	// OnEvent, when non-nil, receives drain progress events.
	OnEvent func(DrainEvent)
}

// DrainReport is the result of draining one instance.
type DrainReport struct {
	Instance InstanceID
	// RoomsBefore is the number of room entries attached when draining started.
	RoomsBefore int
	Records     []MigrationRecord
	Errors      []error
	// WaitedGameRooms lists rooms that were still PhasePlaying when the drain
	// reached them and therefore kept serving on the source until the match
	// finished.
	WaitedGameRooms []RoomID
	Events          []DrainEvent
	StartedAt       time.Time
	Duration        time.Duration
}

func (report *DrainReport) emit(event DrainEvent, onEvent func(DrainEvent)) {
	report.Events = append(report.Events, event)
	if onEvent != nil {
		onEvent(event)
	}
}

// DrainInstance marks an instance draining and hands every non-playing room
// to a healthy instance. When ProtectActiveGames is set, in-progress matches
// stay on the source and the drain waits for them to finish before their room
// is migrated. The instance itself stays registered until RemoveInstance.
func (cluster *Cluster) DrainInstance(ctx context.Context, id InstanceID, options DrainOptions) (*DrainReport, error) {
	host, ok := cluster.Host(id)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrInstanceNotFound, id)
	}
	host.SetDraining(true)

	report := &DrainReport{
		Instance:  id,
		StartedAt: timeNow(),
	}
	report.RoomsBefore = host.RoomCount()

	concurrency := options.Concurrency
	if concurrency <= 0 {
		concurrency = cluster.config.MigrationConcurrency
	}
	pollInterval := options.GamePollInterval
	if pollInterval <= 0 {
		pollInterval = 2 * time.Millisecond
	}
	waited := make(map[RoomID]struct{})

	for {
		if err := ctx.Err(); err != nil {
			report.Duration = time.Since(report.StartedAt)
			return report, err
		}

		rooms := host.Rooms()
		sort.Slice(rooms, func(i, j int) bool { return rooms[i].ID() < rooms[j].ID() })

		var migratable []*Room
		var playing []*Room
		for _, room := range rooms {
			switch room.Phase() {
			case PhaseClosed, PhaseMigrated:
				continue
			case PhaseMigrating:
				continue
			case PhasePlaying:
				if options.ProtectActiveGames {
					playing = append(playing, room)
					continue
				}
			}
			migratable = append(migratable, room)
		}

		if len(migratable) > 0 {
			if err := cluster.drainWave(ctx, host, id, migratable, concurrency, report, options.OnEvent); err != nil {
				report.Duration = time.Since(report.StartedAt)
				return report, err
			}
		}

		if len(playing) == 0 {
			break
		}

		for _, room := range playing {
			roomID := room.ID()
			if _, seen := waited[roomID]; seen {
				continue
			}
			waited[roomID] = struct{}{}
			report.WaitedGameRooms = append(report.WaitedGameRooms, roomID)
			report.emit(DrainEvent{
				Type:     DrainEventWaitingForGame,
				Instance: id,
				Room:     roomID,
				Phase:    PhasePlaying,
			}, options.OnEvent)
		}

		if err := waitContext(ctx, pollInterval); err != nil {
			report.Duration = time.Since(report.StartedAt)
			return report, ctx.Err()
		}
	}

	report.Duration = time.Since(report.StartedAt)
	if len(report.Errors) > 0 {
		return report, errors.Join(report.Errors...)
	}
	host.ClearRooms()
	return report, nil
}

// drainWave migrates a bounded concurrent batch of rooms off one host.
func (cluster *Cluster) drainWave(ctx context.Context, host *Host, source InstanceID, rooms []*Room, concurrency int, report *DrainReport, onEvent func(DrainEvent)) error {
	semaphore := make(chan struct{}, concurrency)
	var waitGroup sync.WaitGroup
	var reportMu sync.Mutex

	for _, room := range rooms {
		roomID := room.ID()
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			select {
			case semaphore <- struct{}{}:
				defer func() { <-semaphore }()
			case <-ctx.Done():
				reportMu.Lock()
				report.Errors = append(report.Errors, ctx.Err())
				reportMu.Unlock()
				return
			}

			targetID, chooseErr := cluster.ChooseTarget(source, roomID)
			var record MigrationRecord
			var migrateErr error
			if chooseErr == nil {
				record, migrateErr = cluster.MigrateRoom(ctx, roomID, targetID)
			} else {
				migrateErr = chooseErr
			}

			reportMu.Lock()
			report.Records = append(report.Records, record)
			if migrateErr != nil {
				report.Errors = append(report.Errors, migrateErr)
			} else {
				host.RemoveRoom(roomID)
				report.emit(DrainEvent{
					Type:     DrainEventMigrated,
					Instance: source,
					Room:     roomID,
					Phase:    record.PhaseAtStart,
				}, onEvent)
			}
			reportMu.Unlock()
		}()
	}
	waitGroup.Wait()

	reportMu.Lock()
	defer reportMu.Unlock()
	if len(report.Errors) > 0 {
		return errors.Join(report.Errors...)
	}
	return nil
}

// RemoveInstance drains the instance and then removes it from the fleet.
func (cluster *Cluster) RemoveInstance(ctx context.Context, id InstanceID, options DrainOptions) (*DrainReport, error) {
	report, err := cluster.DrainInstance(ctx, id, options)
	if err != nil {
		return report, err
	}
	cluster.hostMu.Lock()
	delete(cluster.hosts, id)
	cluster.hostMu.Unlock()
	return report, nil
}

// ConsistencyReport describes stable routing and attachment state.
type ConsistencyReport struct {
	LiveHosts       int
	Placements      int
	MissingHosts    []RoomID
	MissingRooms    []RoomID
	OwnerMismatches []RoomID
	EpochMismatches []RoomID
	MigratingRooms  []RoomID
	OrphanRooms     []RoomID
}

func (report *ConsistencyReport) Err() error {
	var problems []error
	add := func(label string, rooms []RoomID) {
		if len(rooms) > 0 {
			problems = append(problems, fmt.Errorf("%s: %v", label, rooms))
		}
	}
	add("missing hosts", report.MissingHosts)
	add("missing rooms", report.MissingRooms)
	add("owner mismatches", report.OwnerMismatches)
	add("epoch mismatches", report.EpochMismatches)
	add("rooms left migrating", report.MigratingRooms)
	add("orphan rooms on live hosts", report.OrphanRooms)
	return errors.Join(problems...)
}

// Verify checks the single-placement invariant after a stable scaling step.
func (cluster *Cluster) Verify() (*ConsistencyReport, error) {
	cluster.hostMu.RLock()
	hosts := make(map[InstanceID]*Host, len(cluster.hosts))
	for id, host := range cluster.hosts {
		hosts[id] = host
	}
	cluster.hostMu.RUnlock()

	placements := cluster.registry.Snapshot()
	report := &ConsistencyReport{LiveHosts: len(hosts), Placements: len(placements)}

	for roomID, placement := range placements {
		host, ok := hosts[placement.InstanceID]
		if !ok {
			report.MissingHosts = append(report.MissingHosts, roomID)
			continue
		}
		room, ok := host.Room(roomID)
		if !ok {
			report.MissingRooms = append(report.MissingRooms, roomID)
			continue
		}
		info := room.Info()
		if info.Owner != placement.InstanceID {
			report.OwnerMismatches = append(report.OwnerMismatches, roomID)
		}
		if info.Epoch != placement.Epoch {
			report.EpochMismatches = append(report.EpochMismatches, roomID)
		}
		if info.Phase == PhaseMigrating {
			report.MigratingRooms = append(report.MigratingRooms, roomID)
		}
	}

	for instanceID, host := range hosts {
		for roomID, room := range host.RoomsSnapshot() {
			placement, ok := placements[roomID]
			if !ok || placement.InstanceID != instanceID {
				report.OrphanRooms = append(report.OrphanRooms, room.ID())
			}
		}
	}

	sort.Slice(report.MissingHosts, func(i, j int) bool { return report.MissingHosts[i] < report.MissingHosts[j] })
	sort.Slice(report.MissingRooms, func(i, j int) bool { return report.MissingRooms[i] < report.MissingRooms[j] })
	sort.Slice(report.OwnerMismatches, func(i, j int) bool { return report.OwnerMismatches[i] < report.OwnerMismatches[j] })
	sort.Slice(report.EpochMismatches, func(i, j int) bool { return report.EpochMismatches[i] < report.EpochMismatches[j] })
	sort.Slice(report.MigratingRooms, func(i, j int) bool { return report.MigratingRooms[i] < report.MigratingRooms[j] })
	sort.Slice(report.OrphanRooms, func(i, j int) bool { return report.OrphanRooms[i] < report.OrphanRooms[j] })
	return report, report.Err()
}

// CheckVisibility confirms that every requested player is in the same live
// room aggregate named by the current placement.
func (cluster *Cluster) CheckVisibility(roomID RoomID, players ...PlayerID) (Placement, error) {
	placement, ok := cluster.registry.Get(roomID)
	if !ok {
		return Placement{}, fmt.Errorf("%w: %s", ErrRoomNotFound, roomID)
	}
	host, ok := cluster.Host(placement.InstanceID)
	if !ok {
		return placement, fmt.Errorf("%w: %s", ErrInstanceNotFound, placement.InstanceID)
	}
	room, ok := host.Room(roomID)
	if !ok {
		return placement, fmt.Errorf("%w: instance=%s room=%s", ErrRoomNotFound, placement.InstanceID, roomID)
	}
	info := room.Info()
	if info.Phase == PhaseMigrating {
		return placement, fmt.Errorf("%w: %s", ErrMigrating, roomID)
	}
	for _, playerID := range players {
		if !room.HasPlayer(playerID) {
			return placement, fmt.Errorf("%w: room=%s player=%s", ErrPlayerNotInRoom, roomID, playerID)
		}
	}
	return placement, nil
}

// InspectRoom returns a race-free read model for the current owner.
func (cluster *Cluster) InspectRoom(roomID RoomID) (RoomInfo, error) {
	placement, ok := cluster.registry.Get(roomID)
	if !ok {
		return RoomInfo{}, fmt.Errorf("%w: %s", ErrRoomNotFound, roomID)
	}
	host, ok := cluster.Host(placement.InstanceID)
	if !ok {
		return RoomInfo{}, fmt.Errorf("%w: %s", ErrInstanceNotFound, placement.InstanceID)
	}
	room, ok := host.Room(roomID)
	if !ok {
		return RoomInfo{}, fmt.Errorf("%w: instance=%s room=%s", ErrRoomNotFound, placement.InstanceID, roomID)
	}
	return room.Info(), nil
}
