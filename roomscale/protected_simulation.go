package roomscale

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ProtectedSimulationConfig drives a ten-round scale-out/scale-in workload
// where every contraction drains a burst instance that hosts in-progress
// matches. The drain must wait for those games instead of migrating them.
type ProtectedSimulationConfig struct {
	Rounds               int
	CoreInstances        int
	BaseRooms            int
	PendingRoomsPerRound int
	GameRoomsPerRound    int
	CommandsPerRoom      int
	GameTicks            int
	GameTickDelay        time.Duration
	MigrationConcurrency int
	MigrationTimeout     time.Duration
	P99Limit             time.Duration
	PollInterval         time.Duration
}

// DefaultProtectedSimulationConfig is the acceptance workload for the
// room-scaling task: ten rounds, three protected games per round.
func DefaultProtectedSimulationConfig() ProtectedSimulationConfig {
	return ProtectedSimulationConfig{
		Rounds:               10,
		CoreInstances:        3,
		BaseRooms:            18,
		PendingRoomsPerRound: 6,
		GameRoomsPerRound:    3,
		CommandsPerRoom:      8,
		GameTicks:            8,
		GameTickDelay:        2 * time.Millisecond,
		MigrationConcurrency: 8,
		MigrationTimeout:     200 * time.Millisecond,
		P99Limit:             MigrationP99Limit,
		PollInterval:         2 * time.Millisecond,
	}
}

// ProtectedRoundReport is the evidence for one expansion/contraction cycle.
type ProtectedRoundReport struct {
	Round           int
	AddedInstance   InstanceID
	RemovedInstance InstanceID
	WaitedGameRooms []RoomID
	Migrations      []MigrationRecord
	Events          []DrainEvent
	P99             time.Duration
}

// ProtectedSimulationReport aggregates the ten-round acceptance evidence.
type ProtectedSimulationReport struct {
	Rounds           []ProtectedRoundReport
	Records          []MigrationRecord
	GameRooms        []RoomID
	WaitedGameRooms  []RoomID
	TotalCommands    int64
	ExpectedCommands int64
	P50              time.Duration
	P99              time.Duration
	Max              time.Duration
	Consistency      *ConsistencyReport
}

type protectedRoom struct {
	id       RoomID
	players  [2]PlayerID
	expected atomic.Int64
}

// RunProtectedSimulation executes the game-protected ten-round scenario and
// fails (returns an error) when routing invariants, command conservation,
// game protection, or the P99 budget are violated.
func RunProtectedSimulation(ctx context.Context, config ProtectedSimulationConfig) (*ProtectedSimulationReport, error) {
	if config.Rounds <= 0 {
		config.Rounds = 10
	}
	if config.CoreInstances <= 0 {
		config.CoreInstances = 3
	}
	if config.BaseRooms < 0 {
		config.BaseRooms = 0
	}
	if config.PendingRoomsPerRound < 0 {
		config.PendingRoomsPerRound = 0
	}
	if config.GameRoomsPerRound <= 0 {
		config.GameRoomsPerRound = 3
	}
	if config.CommandsPerRoom <= 0 {
		config.CommandsPerRoom = 8
	}
	if config.GameTicks <= 0 {
		config.GameTicks = 8
	}
	if config.GameTickDelay <= 0 {
		config.GameTickDelay = 2 * time.Millisecond
	}
	if config.MigrationConcurrency <= 0 {
		config.MigrationConcurrency = 8
	}
	if config.MigrationTimeout <= 0 {
		config.MigrationTimeout = MigrationP99Limit
	}
	if config.P99Limit <= 0 {
		config.P99Limit = MigrationP99Limit
	}
	if config.PollInterval <= 0 {
		config.PollInterval = 2 * time.Millisecond
	}

	cluster := NewCluster(Config{
		MigrationConcurrency: config.MigrationConcurrency,
		MigrationTimeout:     config.MigrationTimeout,
		RetryInterval:        time.Millisecond,
		MaxSubmitAttempts:    4000,
	})

	for index := 0; index < config.CoreInstances; index++ {
		id := InstanceID(fmt.Sprintf("protected-core-%c", 'a'+index))
		if _, err := cluster.AddInstance(id, 1_000_000); err != nil {
			return nil, err
		}
	}

	report := &ProtectedSimulationReport{}
	allRooms := make([]*protectedRoom, 0, config.BaseRooms+config.Rounds*(config.PendingRoomsPerRound+config.GameRoomsPerRound))
	var totalCommands atomic.Int64

	addRoom := func(roomID RoomID, preferred InstanceID) (*protectedRoom, error) {
		playerA := PlayerID(fmt.Sprintf("%s:player-a", roomID))
		playerB := PlayerID(fmt.Sprintf("%s:player-b", roomID))
		if _, _, err := cluster.CreateRoomOn(roomID, preferred, playerA, playerB); err != nil {
			return nil, err
		}
		room := &protectedRoom{id: roomID, players: [2]PlayerID{playerA, playerB}}
		allRooms = append(allRooms, room)
		return room, nil
	}

	sendCommands := func(room *protectedRoom, count int, prefix string) error {
		for index := 0; index < count; index++ {
			playerID := room.players[0]
			if index%2 == 1 {
				playerID = room.players[1]
			}
			command := Command{
				ID:       fmt.Sprintf("%s-%s-%03d", prefix, room.id, index),
				RoomID:   room.id,
				PlayerID: playerID,
				Delta:    1,
			}
			if err := cluster.Submit(ctx, command); err != nil {
				return err
			}
			totalCommands.Add(1)
			room.expected.Add(1)
		}
		return nil
	}

	for index := 0; index < config.BaseRooms; index++ {
		if _, err := addRoom(RoomID(fmt.Sprintf("prot-base-%04d", index)), ""); err != nil {
			return report, err
		}
	}

	for round := 1; round <= config.Rounds; round++ {
		burst := InstanceID(fmt.Sprintf("prot-burst-r%02d", round))
		if _, err := cluster.AddInstance(burst, 1_000_000); err != nil {
			return report, err
		}
		roundReport := ProtectedRoundReport{Round: round, AddedInstance: burst, RemovedInstance: burst}

		for index := 0; index < config.PendingRoomsPerRound; index++ {
			roomID := RoomID(fmt.Sprintf("prot-pending-r%02d-%02d", round, index))
			if _, err := addRoom(roomID, burst); err != nil {
				return report, err
			}
		}

		gameRooms := make([]*protectedRoom, 0, config.GameRoomsPerRound)
		var tickWaitGroup sync.WaitGroup
		gameErrorCh := make(chan error, config.GameRoomsPerRound)
		for index := 0; index < config.GameRoomsPerRound; index++ {
			roomID := RoomID(fmt.Sprintf("prot-game-r%02d-%02d", round, index))
			room, err := addRoom(roomID, burst)
			if err != nil {
				return report, err
			}
			gameRooms = append(gameRooms, room)
			report.GameRooms = append(report.GameRooms, roomID)
			if err := cluster.StartGame(roomID); err != nil {
				return report, err
			}

			tickWaitGroup.Add(1)
			go func(target *protectedRoom, id RoomID) {
				defer tickWaitGroup.Done()
				for tick := 0; tick < config.GameTicks; tick++ {
					select {
					case <-ctx.Done():
						gameErrorCh <- ctx.Err()
						return
					case <-time.After(config.GameTickDelay):
					}
					playerID := target.players[0]
					if tick%2 == 1 {
						playerID = target.players[1]
					}
					command := Command{
						ID:       fmt.Sprintf("prot-tick-r%02d-%s-%03d", round, id, tick),
						RoomID:   id,
						PlayerID: playerID,
						Delta:    1,
					}
					if err := cluster.Submit(ctx, command); err != nil {
						gameErrorCh <- err
						return
					}
					totalCommands.Add(1)
					target.expected.Add(1)
				}
				if err := cluster.EndGame(id); err != nil {
					gameErrorCh <- err
				}
			}(room, roomID)
		}

		var commandWaitGroup sync.WaitGroup
		var commandErrorMu sync.Mutex
		var commandErrors []error
		for _, room := range allRooms {
			commandWaitGroup.Add(1)
			go func(target *protectedRoom) {
				defer commandWaitGroup.Done()
				if err := sendCommands(target, config.CommandsPerRoom, fmt.Sprintf("prot-cmd-r%02d", round)); err != nil {
					commandErrorMu.Lock()
					commandErrors = append(commandErrors, fmt.Errorf("round %d room %s: %w", round, target.id, err))
					commandErrorMu.Unlock()
				}
			}(room)
		}

		var eventMu sync.Mutex
		var events []DrainEvent
		drainReport, drainErr := cluster.RemoveInstance(ctx, burst, DrainOptions{
			Concurrency:        config.MigrationConcurrency,
			ProtectActiveGames: true,
			GamePollInterval:   config.PollInterval,
			OnEvent: func(event DrainEvent) {
				eventMu.Lock()
				events = append(events, event)
				eventMu.Unlock()
			},
		})

		commandWaitGroup.Wait()
		tickWaitGroup.Wait()
		close(gameErrorCh)
		for err := range gameErrorCh {
			if err != nil {
				commandErrors = append(commandErrors, fmt.Errorf("round %d game: %w", round, err))
			}
		}
		if len(commandErrors) > 0 {
			return report, errors.Join(commandErrors...)
		}
		if drainErr != nil {
			return report, fmt.Errorf("round %d protected drain %s: %w", round, burst, drainErr)
		}

		roundReport.WaitedGameRooms = append(roundReport.WaitedGameRooms, drainReport.WaitedGameRooms...)
		roundReport.Events = append(roundReport.Events, events...)
		roundReport.Migrations = append(roundReport.Migrations, drainReport.Records...)
		report.WaitedGameRooms = append(report.WaitedGameRooms, drainReport.WaitedGameRooms...)

		durations := make([]time.Duration, 0, len(drainReport.Records))
		for _, record := range drainReport.Records {
			if record.ID == "" {
				continue
			}
			durations = append(durations, record.Duration)
			report.Records = append(report.Records, record)
		}
		roundReport.P99 = Percentile(durations, 0.99)
		report.Rounds = append(report.Rounds, roundReport)

		consistency, err := cluster.Verify()
		if err != nil {
			return report, fmt.Errorf("round %d consistency: %w", round, err)
		}
		for _, room := range allRooms {
			if _, err := cluster.CheckVisibility(room.id, room.players[0], room.players[1]); err != nil {
				return report, fmt.Errorf("round %d visibility room %s: %w", round, room.id, err)
			}
		}
		metricsSnapshot := cluster.Metrics()
		if metricsSnapshot.FailedMigrations != 0 || metricsSnapshot.ActiveMigrations != 0 {
			return report, fmt.Errorf("round %d migration metrics leaked: %+v", round, metricsSnapshot)
		}
		_ = consistency
	}

	consistency, err := cluster.Verify()
	if err != nil {
		return report, fmt.Errorf("final consistency: %w", err)
	}
	report.Consistency = consistency
	report.TotalCommands = totalCommands.Load()
	for _, room := range allRooms {
		report.ExpectedCommands += room.expected.Load()
	}

	durations := make([]time.Duration, 0, len(report.Records))
	for _, record := range report.Records {
		durations = append(durations, record.Duration)
	}
	report.P50 = Percentile(durations, 0.50)
	report.P99 = Percentile(durations, 0.99)
	report.Max = MaxDuration(durations)

	if report.P99 > config.P99Limit {
		return report, fmt.Errorf("protected scenario migration P99=%s exceeds limit %s (max=%s)", report.P99, config.P99Limit, report.Max)
	}
	if report.TotalCommands != report.ExpectedCommands {
		return report, fmt.Errorf("command count mismatch: applied=%d expected=%d", report.TotalCommands, report.ExpectedCommands)
	}

	for _, room := range allRooms {
		info, err := cluster.InspectRoom(room.id)
		if err != nil {
			return report, fmt.Errorf("inspect room %s: %w", room.id, err)
		}
		expected := room.expected.Load()
		if info.Counter != expected || int64(info.AppliedCommands) != expected {
			return report, fmt.Errorf("state loss or duplication in room %s: counter=%d applied=%d expected=%d",
				room.id, info.Counter, info.AppliedCommands, expected)
		}
		if info.Players != 2 {
			return report, fmt.Errorf("room %s player count=%d want 2", room.id, info.Players)
		}
	}

	waited := make(map[RoomID]struct{}, len(report.WaitedGameRooms))
	for _, roomID := range report.WaitedGameRooms {
		waited[roomID] = struct{}{}
	}
	for _, gameRoomID := range report.GameRooms {
		if _, ok := waited[gameRoomID]; !ok {
			return report, fmt.Errorf("active game room %s was not held on the source during scale-in", gameRoomID)
		}
		var gameMigration *MigrationRecord
		for index := range report.Records {
			if report.Records[index].RoomID == gameRoomID {
				gameMigration = &report.Records[index]
			}
		}
		if gameMigration == nil {
			return report, fmt.Errorf("game room %s was not migrated after its match ended", gameRoomID)
		}
		if gameMigration.PhaseAtStart == PhasePlaying {
			return report, fmt.Errorf("game room %s was migrated while still playing", gameRoomID)
		}
	}
	return report, nil
}
