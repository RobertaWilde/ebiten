package roomscale

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// BenchmarkMigrateRoom alternates one medium-sized room between two hosts and
// mirrors the drain cleanup of the fenced source tombstone.
func BenchmarkMigrateRoom(b *testing.B) {
	cluster := NewCluster(Config{
		MigrationConcurrency: 1,
		MigrationTimeout:     time.Second,
	})
	source, err := cluster.AddInstance("bench-src", 100000)
	if err != nil {
		b.Fatal(err)
	}
	target, err := cluster.AddInstance("bench-dst", 100000)
	if err != nil {
		b.Fatal(err)
	}
	const roomID RoomID = "bench-room"
	if _, _, err := cluster.CreateRoomOn(roomID, source.ID(), "alice", "bob"); err != nil {
		b.Fatal(err)
	}
	for index := 0; index < 32; index++ {
		if err := cluster.Submit(context.Background(), Command{
			ID:       fmt.Sprintf("bench-cmd-%03d", index),
			RoomID:   roomID,
			PlayerID: "alice",
			Delta:    1,
		}); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	current := source.ID()
	for index := 0; index < b.N; index++ {
		destination := target.ID()
		if current == target.ID() {
			destination = source.ID()
		}
		if _, err := cluster.MigrateRoom(context.Background(), roomID, destination); err != nil {
			b.Fatal(err)
		}
		if oldHost, ok := cluster.Host(current); ok {
			oldHost.RemoveRoom(roomID)
		}
		current = destination
	}
}
