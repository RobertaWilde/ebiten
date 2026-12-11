package roomscale

import (
	"context"
	"testing"
	"time"
)

// TestTenRoundsProtectedScaling is the end-to-end acceptance test for the
// complete requirement set: ten consecutive scale-out/scale-in rounds,
// room state consistent after every round, in-progress games never migrated
// during their match, P99 under 200ms, concurrent migrations with exact
// state conservation, and no accumulated anomaly.
func TestTenRoundsProtectedScaling(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	config := DefaultProtectedSimulationConfig()
	report, err := RunProtectedSimulation(ctx, config)
	if err != nil {
		t.Fatalf("protected ten-round scenario failed: %v", err)
	}

	if len(report.Rounds) != config.Rounds {
		t.Fatalf("rounds=%d want %d", len(report.Rounds), config.Rounds)
	}

	wantWaited := config.Rounds * config.GameRoomsPerRound
	if len(report.WaitedGameRooms) != wantWaited {
		t.Fatalf("protected games waited=%d want %d", len(report.WaitedGameRooms), wantWaited)
	}
	for _, round := range report.Rounds {
		if len(round.WaitedGameRooms) != config.GameRoomsPerRound {
			t.Fatalf("round %d waited games=%d want %d", round.Round,
				len(round.WaitedGameRooms), config.GameRoomsPerRound)
		}
		for _, record := range round.Migrations {
			if record.PhaseAtStart == PhasePlaying {
				t.Fatalf("round %d migrated playing room %s", round.Round, record.RoomID)
			}
		}
	}

	if report.Consistency == nil {
		t.Fatal("missing final consistency report")
	}
	if report.P99 > MigrationP99Limit {
		t.Fatalf("protected scenario P99=%s exceeds %s (max=%s)", report.P99, MigrationP99Limit, report.Max)
	}
	if report.TotalCommands != report.ExpectedCommands {
		t.Fatalf("commands applied=%d expected=%d", report.TotalCommands, report.ExpectedCommands)
	}
	if len(report.Records) < config.Rounds*(config.PendingRoomsPerRound+config.GameRoomsPerRound) {
		t.Fatalf("migrations=%d want at least %d", len(report.Records),
			config.Rounds*(config.PendingRoomsPerRound+config.GameRoomsPerRound))
	}

	t.Logf("protected ten rounds: gameRooms=%d waited=%d commands=%d/%d migrations=%d p50=%s p99=%s max=%s",
		len(report.GameRooms), len(report.WaitedGameRooms),
		report.TotalCommands, report.ExpectedCommands, len(report.Records),
		report.P50, report.P99, report.Max)
}
