package roomscale

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestConcurrentMigrationsPreserveAllState migrates many distinct rooms at
// once with a bounded transfer pool and verifies every room's command log and
// score counter survive the handoff. Run under -race as well.
func TestConcurrentMigrationsPreserveAllState(t *testing.T) {
	cluster := NewCluster(Config{
		MigrationConcurrency: 16,
		MigrationTimeout:     2 * time.Second,
		RetryInterval:        time.Millisecond,
		MaxSubmitAttempts:    100,
	})
	source, err := cluster.AddInstance("concurrent-src", 100000)
	if err != nil {
		t.Fatal(err)
	}
	target, err := cluster.AddInstance("concurrent-dst", 100000)
	if err != nil {
		t.Fatal(err)
	}

	const roomCount = 64
	expectedCommands := make(map[RoomID]int, roomCount)
	for index := 0; index < roomCount; index++ {
		roomID := RoomID(fmt.Sprintf("conc-room-%03d", index))
		playerA := PlayerID(fmt.Sprintf("%s:alice", roomID))
		playerB := PlayerID(fmt.Sprintf("%s:bob", roomID))
		if _, _, err := cluster.CreateRoomOn(roomID, source.ID(), playerA, playerB); err != nil {
			t.Fatalf("create %s: %v", roomID, err)
		}
		commandCount := 8 + index%16
		expectedCommands[roomID] = commandCount
		for commandIndex := 0; commandIndex < commandCount; commandIndex++ {
			playerID := playerA
			if commandIndex%2 == 1 {
				playerID = playerB
			}
			if err := cluster.Submit(context.Background(), Command{
				ID:       fmt.Sprintf("%s-cmd-%03d", roomID, commandIndex),
				RoomID:   roomID,
				PlayerID: playerID,
				Delta:    1,
			}); err != nil {
				t.Fatalf("seed %s cmd %d: %v", roomID, commandIndex, err)
			}
		}
	}

	report, err := cluster.DrainInstance(context.Background(), source.ID(), DrainOptions{Concurrency: 16})
	if err != nil {
		t.Fatalf("concurrent drain: %v", err)
	}
	if len(report.Records) != roomCount {
		t.Fatalf("migration records=%d want %d (errors=%v)", len(report.Records), roomCount, report.Errors)
	}
	if metrics := cluster.Metrics(); metrics.FailedMigrations != 0 || metrics.ActiveMigrations != 0 {
		t.Fatalf("migration metrics leaked: %+v", metrics)
	}

	for roomID, expected := range expectedCommands {
		info, err := cluster.InspectRoom(roomID)
		if err != nil {
			t.Fatalf("inspect %s after migration: %v", roomID, err)
		}
		if info.Owner != target.ID() {
			t.Fatalf("%s owner=%s want %s", roomID, info.Owner, target.ID())
		}
		if info.Counter != int64(expected) || info.AppliedCommands != expected {
			t.Fatalf("%s state lost: counter=%d applied=%d want %d",
				roomID, info.Counter, info.AppliedCommands, expected)
		}
		if info.Players != 2 {
			t.Fatalf("%s players=%d want 2", roomID, info.Players)
		}
		if _, err := cluster.CheckVisibility(roomID,
			PlayerID(fmt.Sprintf("%s:alice", roomID)),
			PlayerID(fmt.Sprintf("%s:bob", roomID)),
		); err != nil {
			t.Fatalf("%s visibility after concurrent migration: %v", roomID, err)
		}
	}
	if _, err := cluster.Verify(); err != nil {
		t.Fatalf("cluster verify: %v", err)
	}
}

// TestMigrationP99Within200ms measures the full staged handoff (checkpoint
// encoding, checksum, prepare, activation, CAS, tombstone) for a realistic
// room state and enforces the task's P99 <= 200ms acceptance threshold.
func TestMigrationP99Within200ms(t *testing.T) {
	cluster := NewCluster(DefaultConfig())
	source, err := cluster.AddInstance("p99-src", 100000)
	if err != nil {
		t.Fatal(err)
	}
	target, err := cluster.AddInstance("p99-dst", 100000)
	if err != nil {
		t.Fatal(err)
	}

	const migrationCount = 200
	latencies := make([]time.Duration, 0, migrationCount)
	for index := 0; index < migrationCount; index++ {
		roomID := RoomID(fmt.Sprintf("p99-room-%03d", index))
		playerA := PlayerID(fmt.Sprintf("%s:alice", roomID))
		playerB := PlayerID(fmt.Sprintf("%s:bob", roomID))
		if _, _, err := cluster.CreateRoomOn(roomID, source.ID(), playerA, playerB); err != nil {
			t.Fatalf("create %s: %v", roomID, err)
		}
		for commandIndex := 0; commandIndex < 40; commandIndex++ {
			playerID := playerA
			if commandIndex%2 == 1 {
				playerID = playerB
			}
			if err := cluster.Submit(context.Background(), Command{
				ID:       fmt.Sprintf("%s-cmd-%03d", roomID, commandIndex),
				RoomID:   roomID,
				PlayerID: playerID,
				Delta:    1,
			}); err != nil {
				t.Fatalf("seed %s: %v", roomID, err)
			}
		}
		record, err := cluster.MigrateRoom(context.Background(), roomID, target.ID())
		if err != nil {
			t.Fatalf("migration %d: %v", index, err)
		}
		latencies = append(latencies, record.Duration)
	}

	p50 := Percentile(latencies, 0.50)
	p99 := Percentile(latencies, 0.99)
	maximum := MaxDuration(latencies)
	t.Logf("migration latency n=%d p50=%s p99=%s max=%s limit=%s",
		migrationCount, p50, p99, maximum, MigrationP99Limit)
	if p99 > MigrationP99Limit {
		t.Fatalf("migration P99=%s exceeds 200ms limit (max=%s)", p99, maximum)
	}
}
