package roomscale

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// SimulationConfig is the ten-round scale-out/scale-in acceptance workload.
type SimulationConfig struct {
	Rounds               int
	BaseRooms            int
	NewRoomsPerRound     int
	CommandsPerRoom      int
	MigrationConcurrency int
	MigrationTimeout     time.Duration
	P99Limit             time.Duration
}

func DefaultSimulationConfig() SimulationConfig {
	return SimulationConfig{
		Rounds:               10,
		BaseRooms:            32,
		NewRoomsPerRound:     2,
		CommandsPerRoom:      12,
		MigrationConcurrency: 8,
		MigrationTimeout:     200 * time.Millisecond,
		P99Limit:             200 * time.Millisecond,
	}
}

// RoundReport records one expansion/contraction cycle.
type RoundReport struct {
	Round           int
	AddedInstance   InstanceID
	RemovedInstance InstanceID
	AddedRooms      int
	Commands        int
	Migrations      []MigrationRecord
	P99             time.Duration
}

// SimulationReport contains the acceptance evidence.
type SimulationReport struct {
	Rounds           []RoundReport
	Records          []MigrationRecord
	TotalCommands    int64
	ExpectedCommands int64
	P50              time.Duration
	P99              time.Duration
	Max              time.Duration
	Consistency      *ConsistencyReport
}

type simulatedRoom struct {
	id               RoomID
	players          [2]PlayerID
	expectedCommands int64
}

// RunSimulation alternates adding an instance and new rooms with draining and
// removing the oldest instance. Command traffic runs concurrently with each
// drain. It fails if routing invariants break, commands are lost or
// duplicated, migration counters leak, or P99 exceeds the configured limit.
func RunSimulation(ctx context.Context, config SimulationConfig) (*SimulationReport, error) {
	if config.Rounds <= 0 {
		config.Rounds = 10
	}
	if config.BaseRooms <= 0 {
		config.BaseRooms = 32
	}
	if config.NewRoomsPerRound < 0 {
		config.NewRoomsPerRound = 2
	}
	if config.CommandsPerRoom <= 0 {
		config.CommandsPerRoom = 12
	}
	if config.MigrationConcurrency <= 0 {
		config.MigrationConcurrency = 8
	}
	if config.MigrationTimeout <= 0 {
		config.MigrationTimeout = 200 * time.Millisecond
	}
	if config.P99Limit == 0 {
		config.P99Limit = 200 * time.Millisecond
	}

	cluster := NewCluster(Config{
		MigrationConcurrency: config.MigrationConcurrency,
		MigrationTimeout:     config.MigrationTimeout,
		RetryInterval:        time.Millisecond,
		MaxSubmitAttempts:    2000,
	})

	baseA := InstanceID("instance-base-a")
	baseB := InstanceID("instance-base-b")
	if _, err := cluster.AddInstance(baseA, 1_000_000); err != nil {
		return nil, err
	}
	if _, err := cluster.AddInstance(baseB, 1_000_000); err != nil {
		return nil, err
	}

	rooms := make([]simulatedRoom, 0, config.BaseRooms+config.Rounds*config.NewRoomsPerRound)
	addRoom := func(roomID RoomID, preferred InstanceID) error {
		playerA := PlayerID(fmt.Sprintf("%s:player-a", roomID))
		playerB := PlayerID(fmt.Sprintf("%s:player-b", roomID))
		if _, _, err := cluster.CreateRoomOn(roomID, preferred, playerA, playerB); err != nil {
			return err
		}
		rooms = append(rooms, simulatedRoom{
			id:      roomID,
			players: [2]PlayerID{playerA, playerB},
		})
		return nil
	}

	for index := 0; index < config.BaseRooms; index++ {
		roomID := RoomID(fmt.Sprintf("room-base-%04d", index))
		if err := addRoom(roomID, ""); err != nil {
			return nil, err
		}
	}

	alive := []InstanceID{baseA, baseB}
	report := &SimulationReport{}
	var totalCommands atomic.Int64
	var expectedCommands int64

	for round := 1; round <= config.Rounds; round++ {
		addedInstance := InstanceID(fmt.Sprintf("instance-scale-out-r%02d", round))
		if _, err := cluster.AddInstance(addedInstance, 1_000_000); err != nil {
			return report, err
		}
		alive = append(alive, addedInstance)

		for index := 0; index < config.NewRoomsPerRound; index++ {
			roomID := RoomID(fmt.Sprintf("room-scale-r%02d-%02d", round, index))
			if err := addRoom(roomID, addedInstance); err != nil {
				return report, err
			}
		}

		removedInstance := alive[0]
		alive = alive[1:]

		roundReport := RoundReport{
			Round:           round,
			AddedInstance:   addedInstance,
			RemovedInstance: removedInstance,
			AddedRooms:      config.NewRoomsPerRound,
			Commands:        len(rooms) * config.CommandsPerRoom,
		}
		expectedCommands += int64(roundReport.Commands)

		var commandWaitGroup sync.WaitGroup
		var commandErrorMu sync.Mutex
		var commandErrors []error

		for index := range rooms {
			room := &rooms[index]
			room.expectedCommands += int64(config.CommandsPerRoom)
			commandWaitGroup.Add(1)
			go func() {
				defer commandWaitGroup.Done()
				for commandIndex := 0; commandIndex < config.CommandsPerRoom; commandIndex++ {
					playerID := room.players[0]
					if commandIndex%2 == 1 {
						playerID = room.players[1]
					}
					command := Command{
						ID:       fmt.Sprintf("command-r%02d-%s-%02d", round, room.id, commandIndex),
						RoomID:   room.id,
						PlayerID: playerID,
						Seq:      uint64(commandIndex + 1),
						Delta:    1,
					}
					if err := cluster.Submit(ctx, command); err != nil {
						commandErrorMu.Lock()
						commandErrors = append(commandErrors, fmt.Errorf("round %d room %s: %w", round, room.id, err))
						commandErrorMu.Unlock()
						return
					}
					totalCommands.Add(1)
				}
			}()
		}

		drainReport, err := cluster.RemoveInstance(ctx, removedInstance, DrainOptions{
			Concurrency: config.MigrationConcurrency,
		})
		commandWaitGroup.Wait()

		if len(commandErrors) > 0 {
			return report, fmt.Errorf("round %d command workload failed: %w", round, errors.Join(commandErrors...))
		}
		if err != nil {
			return report, fmt.Errorf("round %d drain %s: %w", round, removedInstance, err)
		}

		roundReport.Migrations = drainReport.Records
		durations := make([]time.Duration, 0, len(drainReport.Records))
		for _, record := range drainReport.Records {
			durations = append(durations, record.Duration)
			report.Records = append(report.Records, record)
		}
		roundReport.P99 = Percentile(durations, 0.99)
		report.Rounds = append(report.Rounds, roundReport)

		consistency, err := cluster.Verify()
		if err != nil {
			return report, fmt.Errorf("round %d consistency: %w", round, err)
		}
		for _, room := range rooms {
			if _, err := cluster.CheckVisibility(room.id, room.players[0], room.players[1]); err != nil {
				return report, fmt.Errorf("round %d visibility room %s: %w", round, room.id, err)
			}
		}
		metrics := cluster.Metrics()
		if metrics.ActiveMigrations != 0 || metrics.FailedMigrations != 0 {
			return report, fmt.Errorf("round %d migration metrics leaked: %+v", round, metrics)
		}
		if metrics.TotalMigrations != int64(len(report.Records)) {
			return report, fmt.Errorf("round %d migration counter mismatch: metrics=%d records=%d",
				round, metrics.TotalMigrations, len(report.Records))
		}
		_ = consistency
	}

	consistency, err := cluster.Verify()
	if err != nil {
		return report, fmt.Errorf("final consistency: %w", err)
	}
	report.Consistency = consistency
	report.TotalCommands = totalCommands.Load()
	report.ExpectedCommands = expectedCommands

	durations := make([]time.Duration, 0, len(report.Records))
	for _, record := range report.Records {
		durations = append(durations, record.Duration)
	}
	report.P50 = Percentile(durations, 0.50)
	report.P99 = Percentile(durations, 0.99)
	report.Max = MaxDuration(durations)

	if report.TotalCommands != expectedCommands {
		return report, fmt.Errorf("command count mismatch: applied=%d expected=%d", report.TotalCommands, expectedCommands)
	}
	for _, room := range rooms {
		info, err := cluster.InspectRoom(room.id)
		if err != nil {
			return report, fmt.Errorf("inspect room %s: %w", room.id, err)
		}
		if info.Counter != room.expectedCommands {
			return report, fmt.Errorf("state loss or duplication in room %s: counter=%d expected=%d",
				room.id, info.Counter, room.expectedCommands)
		}
		if int64(info.AppliedCommands) != room.expectedCommands {
			return report, fmt.Errorf("idempotency log mismatch in room %s: applied=%d expected=%d",
				room.id, info.AppliedCommands, room.expectedCommands)
		}
		if info.Players != 2 {
			return report, fmt.Errorf("room %s player count=%d want 2", room.id, info.Players)
		}
	}
	if config.P99Limit > 0 && report.P99 > config.P99Limit {
		return report, fmt.Errorf("migration P99=%s exceeds limit %s (max=%s)", report.P99, config.P99Limit, report.Max)
	}
	return report, nil
}
