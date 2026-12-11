package roomscale

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

var (
	errStageBoom    = errors.New("simulated stage transport failure")
	errActivateBoom = errors.New("simulated activate transport failure")
)

func newFaultTestCluster(t *testing.T, timeout time.Duration) (*Cluster, *Host, *Host, RoomID) {
	t.Helper()
	cluster := NewCluster(Config{
		MigrationConcurrency: 4,
		MigrationTimeout:     timeout,
		RetryInterval:        time.Millisecond,
		MaxSubmitAttempts:    10,
	})
	source, err := cluster.AddInstance("fault-source", 1000)
	if err != nil {
		t.Fatal(err)
	}
	target, err := cluster.AddInstance("fault-target", 1000)
	if err != nil {
		t.Fatal(err)
	}
	const roomID RoomID = "fault-room"
	if _, _, err := cluster.CreateRoomOn(roomID, source.ID(), "player-a", "player-b"); err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 5; index++ {
		if err := cluster.Submit(context.Background(), Command{
			ID:       fmt.Sprintf("fault-before-%02d", index),
			RoomID:   roomID,
			PlayerID: "player-a",
			Delta:    1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	return cluster, source, target, roomID
}

func assertRoomStillOnSource(t *testing.T, cluster *Cluster, source *Host, roomID RoomID, wantCounter int64) {
	t.Helper()
	placement, ok := cluster.Registry().Get(roomID)
	if !ok {
		t.Fatal("placement disappeared after failed migration")
	}
	if placement.InstanceID != source.ID() || placement.Epoch != 1 {
		t.Fatalf("placement after rollback=%+v want owner=%s epoch=1", placement, source.ID())
	}
	info, err := cluster.InspectRoom(roomID)
	if err != nil {
		t.Fatal(err)
	}
	if info.Owner != source.ID() || info.Phase == PhaseMigrating {
		t.Fatalf("source room not restored: info=%+v", info)
	}
	if info.Counter != wantCounter || info.AppliedCommands != int(wantCounter) {
		t.Fatalf("state changed after rollback: info=%+v want counter=%d", info, wantCounter)
	}
	if _, ok := source.Room(roomID); !ok {
		t.Fatal("source room entry missing")
	}
}

func TestMigrationPrepareFailureRollsBack(t *testing.T) {
	cluster, source, target, roomID := newFaultTestCluster(t, 200*time.Millisecond)
	cluster.injectFaults(&migrationFaults{prepareErr: errStageBoom})

	_, err := cluster.MigrateRoom(context.Background(), roomID, target.ID())
	if !errors.Is(err, errStageBoom) {
		t.Fatalf("expected stage error, got %v", err)
	}
	assertRoomStillOnSource(t, cluster, source, roomID, 5)
	if _, ok := target.Room(roomID); ok {
		t.Fatal("destination copy must not exist after a prepare failure")
	}
	if err := cluster.Submit(context.Background(), Command{
		ID: "after-rollback-write", RoomID: roomID, PlayerID: "player-b", Delta: 1,
	}); err != nil {
		t.Fatalf("source must keep serving after rollback: %v", err)
	}
	info, _ := cluster.InspectRoom(roomID)
	if info.Counter != 6 {
		t.Fatalf("post-rollback counter=%d want 6", info.Counter)
	}
	snapshot := cluster.Metrics()
	if snapshot.FailedMigrations != 1 || snapshot.ActiveMigrations != 0 || snapshot.TotalMigrations != 0 {
		t.Fatalf("migration metrics leaked: %+v", snapshot)
	}
	if history := cluster.MigrationHistory(); len(history) != 0 {
		t.Fatalf("failed migration must not be recorded as committed: %+v", history)
	}
}

func TestMigrationActivateFailureDiscardsDestinationAndRollsBack(t *testing.T) {
	cluster, source, target, roomID := newFaultTestCluster(t, 200*time.Millisecond)
	cluster.injectFaults(&migrationFaults{activateErr: errActivateBoom})

	_, err := cluster.MigrateRoom(context.Background(), roomID, target.ID())
	if !errors.Is(err, errActivateBoom) {
		t.Fatalf("expected activate error, got %v", err)
	}
	assertRoomStillOnSource(t, cluster, source, roomID, 5)
	if _, ok := target.Room(roomID); ok {
		t.Fatal("staged destination copy must be discarded after activate failure")
	}
	if _, err := cluster.Verify(); err != nil {
		t.Fatalf("cluster consistency after rollback: %v", err)
	}
}

func TestMigrationDeadlineRollsBack(t *testing.T) {
	cluster, source, target, roomID := newFaultTestCluster(t, 25*time.Millisecond)
	cluster.injectFaults(&migrationFaults{prepareDelay: 80 * time.Millisecond})

	start := time.Now()
	_, err := cluster.MigrateRoom(context.Background(), roomID, target.ID())
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("deadline enforcement took %s", elapsed)
	}
	assertRoomStillOnSource(t, cluster, source, roomID, 5)
	snapshot := cluster.Metrics()
	if snapshot.FailedMigrations != 1 || snapshot.ActiveMigrations != 0 {
		t.Fatalf("metrics after timeout: %+v", snapshot)
	}
}
