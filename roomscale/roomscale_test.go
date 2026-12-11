package roomscale

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestTenScaleRoundsNoAccumulation(t *testing.T) {
	report, err := RunSimulation(context.Background(), DefaultSimulationConfig())
	if err != nil {
		t.Fatalf("ten-round scale simulation failed: %v", err)
	}

	const expectedRooms = 32 + 10*2
	if len(report.Rounds) != 10 {
		t.Fatalf("rounds=%d want 10", len(report.Rounds))
	}
	if report.Consistency == nil {
		t.Fatal("missing final consistency report")
	}
	if report.Consistency.Placements != expectedRooms {
		t.Fatalf("placements=%d want %d", report.Consistency.Placements, expectedRooms)
	}
	if report.Consistency.LiveHosts != 2 {
		t.Fatalf("live hosts=%d want 2", report.Consistency.LiveHosts)
	}
	if report.P99 > 200*time.Millisecond {
		t.Fatalf("P99=%s exceeds 200ms", report.P99)
	}
	if report.TotalCommands != report.ExpectedCommands {
		t.Fatalf("commands=%d expected=%d", report.TotalCommands, report.ExpectedCommands)
	}
	t.Logf("ten rounds: rooms=%d commands=%d migrations=%d p50=%s p99=%s max=%s",
		report.Consistency.Placements, report.TotalCommands, len(report.Records),
		report.P50, report.P99, report.Max)
}

func TestMatchBindsBothPlayersToSamePlacement(t *testing.T) {
	cluster := NewCluster(DefaultConfig())
	if _, err := cluster.AddInstance("instance-a", 100); err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.AddInstance("instance-b", 100); err != nil {
		t.Fatal(err)
	}

	roomID := RoomID("match-room-1")
	room, placement, err := cluster.CreateMatchedRoom(roomID, "alice", "bob")
	if err != nil {
		t.Fatalf("create matched room: %v", err)
	}
	if room.Info().Owner != placement.InstanceID {
		t.Fatalf("room owner=%s placement=%s", room.Info().Owner, placement.InstanceID)
	}
	visibility, err := cluster.CheckVisibility(roomID, "alice", "bob")
	if err != nil {
		t.Fatalf("both players should be visible in one room: %v", err)
	}
	if visibility.InstanceID != placement.InstanceID {
		t.Fatalf("visibility placement=%s want %s", visibility.InstanceID, placement.InstanceID)
	}
}

func TestMigrationPreservesStateAndRouting(t *testing.T) {
	cluster := NewCluster(DefaultConfig())
	source, err := cluster.AddInstance("source", 100)
	if err != nil {
		t.Fatal(err)
	}
	target, err := cluster.AddInstance("target", 100)
	if err != nil {
		t.Fatal(err)
	}

	roomID := RoomID("state-room")
	if _, _, err := cluster.CreateRoomOn(roomID, source.ID(), "player-a", "player-b"); err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 37; index++ {
		command := Command{
			ID:       fmt.Sprintf("before-%03d", index),
			RoomID:   roomID,
			PlayerID: "player-a",
			Delta:    1,
		}
		if err := cluster.Submit(context.Background(), command); err != nil {
			t.Fatalf("submit before migration %d: %v", index, err)
		}
	}

	record, err := cluster.MigrateRoom(context.Background(), roomID, target.ID())
	if err != nil {
		t.Fatalf("migrate source to target: %v", err)
	}
	source.RemoveRoom(roomID)

	info, err := cluster.InspectRoom(roomID)
	if err != nil {
		t.Fatal(err)
	}
	if info.Owner != target.ID() || info.Epoch != record.Epoch || info.Counter != 37 || info.AppliedCommands != 37 {
		t.Fatalf("post-migration info=%+v record=%+v", info, record)
	}
	if _, err := cluster.CheckVisibility(roomID, "player-a", "player-b"); err != nil {
		t.Fatalf("visibility after migration: %v", err)
	}

	if err := cluster.Submit(context.Background(), Command{
		ID:       "after-migration-1",
		RoomID:   roomID,
		PlayerID: "player-b",
		Delta:    1,
	}); err != nil {
		t.Fatalf("submit after migration: %v", err)
	}

	back, err := cluster.MigrateRoom(context.Background(), roomID, source.ID())
	if err != nil {
		t.Fatalf("migrate back: %v", err)
	}
	target.RemoveRoom(roomID)

	info, err = cluster.InspectRoom(roomID)
	if err != nil {
		t.Fatal(err)
	}
	if info.Owner != source.ID() || info.Epoch != back.Epoch || info.Counter != 38 || info.AppliedCommands != 38 {
		t.Fatalf("post-return info=%+v back=%+v", info, back)
	}
	if _, err := cluster.Verify(); err != nil {
		t.Fatalf("verify after cleanup: %v", err)
	}
}

func TestConcurrentDuplicateCommandAppliesOnce(t *testing.T) {
	cluster := NewCluster(DefaultConfig())
	if _, err := cluster.AddInstance("one", 100); err != nil {
		t.Fatal(err)
	}
	roomID := RoomID("idempotent-room")
	if _, _, err := cluster.CreateMatchedRoom(roomID, "player"); err != nil {
		t.Fatal(err)
	}

	const goroutines = 128
	var waitGroup sync.WaitGroup
	errCh := make(chan error, goroutines)
	for index := 0; index < goroutines; index++ {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			err := cluster.Submit(context.Background(), Command{
				ID:       "same-command",
				RoomID:   roomID,
				PlayerID: "player",
				Delta:    1,
			})
			if err != nil {
				errCh <- err
			}
		}()
	}
	waitGroup.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	info, err := cluster.InspectRoom(roomID)
	if err != nil {
		t.Fatal(err)
	}
	if info.Counter != 1 || info.AppliedCommands != 1 {
		t.Fatalf("counter=%d applied=%d want 1/1", info.Counter, info.AppliedCommands)
	}
}

func TestPercentileNearestRank(t *testing.T) {
	durations := []time.Duration{
		time.Millisecond, 2 * time.Millisecond, 3 * time.Millisecond,
		4 * time.Millisecond, 5 * time.Millisecond, 100 * time.Millisecond,
	}
	if got := Percentile(durations, 0.99); got != 100*time.Millisecond {
		t.Fatalf("P99=%s want 100ms", got)
	}
	if got := Percentile(durations, 0.5); got != 3*time.Millisecond {
		t.Fatalf("P50=%s want 3ms", got)
	}
}
