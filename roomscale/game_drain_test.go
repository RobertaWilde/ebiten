package roomscale

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestScaleInKeepsActiveGameOnSource is the deterministic acceptance check for
// "缩容时进行中的对局不受影响": the drain observes the Playing room, waits
// without migrating it while ticks keep landing, and only hands the room over
// after the match ends.
func TestScaleInKeepsActiveGameOnSource(t *testing.T) {
	cluster := NewCluster(Config{
		MigrationConcurrency: 4,
		MigrationTimeout:     200 * time.Millisecond,
		RetryInterval:        time.Millisecond,
		MaxSubmitAttempts:    2000,
	})
	victim, err := cluster.AddInstance("game-host", 1000)
	if err != nil {
		t.Fatal(err)
	}
	safe, err := cluster.AddInstance("safe-host", 1000)
	if err != nil {
		t.Fatal(err)
	}

	const roomID RoomID = "live-game-room"
	if _, placement, err := cluster.CreateRoomOn(roomID, victim.ID(), "alice", "bob"); err != nil {
		t.Fatalf("create room on victim: %v", err)
	} else if placement.InstanceID != victim.ID() {
		t.Fatalf("placement owner=%s want %s", placement.InstanceID, victim.ID())
	}
	if err := cluster.StartGame(roomID); err != nil {
		t.Fatalf("start game: %v", err)
	}
	for index := 0; index < 3; index++ {
		if err := cluster.Submit(context.Background(), Command{
			ID: fmt.Sprintf("pre-game-tick-%02d", index), RoomID: roomID,
			PlayerID: "alice", Delta: 1,
		}); err != nil {
			t.Fatalf("pre-drain tick %d: %v", index, err)
		}
	}

	eventCh := make(chan DrainEvent, 16)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	done := make(chan struct{})
	var report *DrainReport
	var drainErr error
	go func() {
		defer close(done)
		report, drainErr = cluster.RemoveInstance(ctx, victim.ID(), DrainOptions{
			Concurrency:        4,
			ProtectActiveGames: true,
			GamePollInterval:   2 * time.Millisecond,
			OnEvent: func(event DrainEvent) {
				eventCh <- event
			},
		})
	}()

	select {
	case event := <-eventCh:
		if event.Type != DrainEventWaitingForGame || event.Room != roomID || event.Phase != PhasePlaying {
			t.Fatalf("unexpected drain event: %+v", event)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("drain did not observe the active game within 5s")
	}

	info, err := cluster.InspectRoom(roomID)
	if err != nil {
		t.Fatal(err)
	}
	if info.Owner != victim.ID() || info.Phase != PhasePlaying {
		t.Fatalf("active game moved during drain wait: info=%+v", info)
	}

	for index := 0; index < 5; index++ {
		playerID := PlayerID("alice")
		if index%2 == 1 {
			playerID = "bob"
		}
		if err := cluster.Submit(context.Background(), Command{
			ID:       fmt.Sprintf("during-drain-tick-%02d", index),
			RoomID:   roomID,
			PlayerID: playerID,
			Delta:    1,
		}); err != nil {
			t.Fatalf("tick during drain wait %d: %v", index, err)
		}
	}

	if visibility, err := cluster.CheckVisibility(roomID, "alice", "bob"); err != nil {
		t.Fatalf("both players must remain visible on the source: %v", err)
	} else if visibility.InstanceID != victim.ID() {
		t.Fatalf("visibility owner=%s want source %s", visibility.InstanceID, victim.ID())
	}
	for _, record := range cluster.MigrationHistory() {
		if record.RoomID == roomID {
			t.Fatalf("active game was migrated while Playing: %+v", record)
		}
	}

	if err := cluster.EndGame(roomID); err != nil {
		t.Fatalf("end game: %v", err)
	}

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("protected drain did not finish after game ended")
	}
	if drainErr != nil {
		t.Fatalf("protected drain failed: %v", drainErr)
	}
	if report == nil || len(report.WaitedGameRooms) != 1 || report.WaitedGameRooms[0] != roomID {
		t.Fatalf("drain report did not record the waited game: %+v", report)
	}
	if len(report.Records) != 1 || report.Records[0].RoomID != roomID {
		t.Fatalf("expected exactly one migration of the finished game, got %+v", report.Records)
	}
	migration := report.Records[0]
	if migration.Source != victim.ID() || migration.Target != safe.ID() {
		t.Fatalf("migration route=%s->%s want %s->%s", migration.Source, migration.Target, victim.ID(), safe.ID())
	}
	if migration.PhaseAtStart == PhasePlaying {
		t.Fatalf("game room migrated while still playing (phase=%s)", migration.PhaseAtStart)
	}

	info, err = cluster.InspectRoom(roomID)
	if err != nil {
		t.Fatal(err)
	}
	if info.Owner != safe.ID() {
		t.Fatalf("post-drain owner=%s want %s", info.Owner, safe.ID())
	}
	if info.Counter != 8 || info.AppliedCommands != 8 || info.Players != 2 {
		t.Fatalf("game state lost across protected handoff: %+v", info)
	}
	if _, err := cluster.CheckVisibility(roomID, "alice", "bob"); err != nil {
		t.Fatalf("visibility after protected migration: %v", err)
	}
	if _, ok := cluster.Host(victim.ID()); ok {
		t.Fatal("draining instance should be removed from the fleet")
	}
	if _, err := cluster.Verify(); err != nil {
		t.Fatalf("final consistency: %v", err)
	}
}

// TestScaleOutKeepsPlacementsStable proves that adding instances never moves
// existing rooms and that every room keeps a single routable placement while
// the topology grows.
func TestScaleOutKeepsPlacementsStable(t *testing.T) {
	cluster := NewCluster(DefaultConfig())
	if _, err := cluster.AddInstance("scale-core-a", 1000); err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.AddInstance("scale-core-b", 1000); err != nil {
		t.Fatal(err)
	}

	const roomCount = 24
	roomIDs := make([]RoomID, 0, roomCount)
	ownersBefore := make(map[RoomID]InstanceID, roomCount)
	for index := 0; index < roomCount; index++ {
		roomID := RoomID(fmt.Sprintf("scale-out-room-%02d", index))
		_, placement, err := cluster.CreateMatchedRoom(
			roomID,
			PlayerID(fmt.Sprintf("%s:alice", roomID)),
			PlayerID(fmt.Sprintf("%s:bob", roomID)),
		)
		if err != nil {
			t.Fatalf("create room %s: %v", roomID, err)
		}
		roomIDs = append(roomIDs, roomID)
		ownersBefore[roomID] = placement.InstanceID
	}

	for _, added := range []InstanceID{"scale-new-c", "scale-new-d"} {
		if _, err := cluster.AddInstance(added, 1000); err != nil {
			t.Fatalf("scale out add %s: %v", added, err)
		}
		if _, err := cluster.Verify(); err != nil {
			t.Fatalf("consistency after adding %s: %v", added, err)
		}
		for _, roomID := range roomIDs {
			placement, ok := cluster.Registry().Get(roomID)
			if !ok {
				t.Fatalf("placement missing for %s", roomID)
			}
			if placement.InstanceID != ownersBefore[roomID] {
				t.Fatalf("scale-out moved room %s from %s to %s", roomID, ownersBefore[roomID], placement.InstanceID)
			}
			if _, err := cluster.CheckVisibility(roomID,
				PlayerID(fmt.Sprintf("%s:alice", roomID)),
				PlayerID(fmt.Sprintf("%s:bob", roomID)),
			); err != nil {
				t.Fatalf("visibility for %s during scale-out: %v", roomID, err)
			}
		}
	}

	for index := 0; index < 8; index++ {
		roomID := RoomID(fmt.Sprintf("scale-out-new-%02d", index))
		if _, _, err := cluster.CreateMatchedRoom(roomID,
			PlayerID(fmt.Sprintf("%s:alice", roomID)),
			PlayerID(fmt.Sprintf("%s:bob", roomID)),
		); err != nil {
			t.Fatalf("new room after scale-out %s: %v", roomID, err)
		}
	}
	if _, err := cluster.Verify(); err != nil {
		t.Fatalf("final consistency: %v", err)
	}
}
