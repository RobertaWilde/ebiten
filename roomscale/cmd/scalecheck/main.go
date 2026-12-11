package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"roomscale"
)

func main() {
	rounds := flag.Int("rounds", 10, "number of scale-out/scale-in rounds")
	baseRooms := flag.Int("base-rooms", 32, "rooms created before the first round")
	newRoomsPerRound := flag.Int("new-rooms-per-round", 2, "rooms placed on each scale-out instance")
	commandsPerRoom := flag.Int("commands-per-room", 12, "concurrent commands sent to each room per round")
	concurrency := flag.Int("concurrency", 8, "concurrent room migrations per drain")
	p99Limit := flag.Duration("p99-limit", 200*time.Millisecond, "maximum allowed migration P99")
	protected := flag.Bool("protected", false, "run the game-protected ten-round scale scenario")
	coreInstances := flag.Int("core-instances", 3, "core instances for the protected scenario")
	baseRoomsProtected := flag.Int("protected-base-rooms", 18, "pre-created core rooms in protected mode")
	pendingRooms := flag.Int("pending-rooms", 6, "non-playing rooms placed on each burst instance")
	gameRooms := flag.Int("game-rooms", 3, "in-progress games placed on each burst instance")
	gameTicks := flag.Int("game-ticks", 8, "ticks driven per protected game")
	gameTickDelay := flag.Duration("game-tick-delay", 2*time.Millisecond, "delay between protected game ticks")
	flag.Parse()

	if *protected {
		config := roomscale.DefaultProtectedSimulationConfig()
		config.Rounds = *rounds
		config.CoreInstances = *coreInstances
		config.BaseRooms = *baseRoomsProtected
		config.PendingRoomsPerRound = *pendingRooms
		config.GameRoomsPerRound = *gameRooms
		config.CommandsPerRoom = *commandsPerRoom
		config.GameTicks = *gameTicks
		config.GameTickDelay = *gameTickDelay
		config.MigrationConcurrency = *concurrency
		config.P99Limit = *p99Limit

		report, err := roomscale.RunProtectedSimulation(context.Background(), config)
		if report != nil {
			for _, round := range report.Rounds {
				fmt.Printf("protected round=%02d added=%s removed=%s waitedGames=%d migrations=%d p99=%s\n",
					round.Round, round.AddedInstance, round.RemovedInstance,
					len(round.WaitedGameRooms), len(round.Migrations), round.P99)
			}
			if report.Consistency != nil {
				fmt.Printf("final hosts=%d placements=%d\n", report.Consistency.LiveHosts, report.Consistency.Placements)
			}
			fmt.Printf("protected commands=%d expected=%d gameRooms=%d waited=%d migrations=%d p50=%s p99=%s max=%s limit=%s\n",
				report.TotalCommands, report.ExpectedCommands, len(report.GameRooms),
				len(report.WaitedGameRooms), len(report.Records),
				report.P50, report.P99, report.Max, config.P99Limit)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "SCALE_CHECK_FAILED: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("SCALE_CHECK_OK_PROTECTED")
		return
	}

	config := roomscale.DefaultSimulationConfig()
	config.Rounds = *rounds
	config.BaseRooms = *baseRooms
	config.NewRoomsPerRound = *newRoomsPerRound
	config.CommandsPerRoom = *commandsPerRoom
	config.MigrationConcurrency = *concurrency
	config.P99Limit = *p99Limit

	report, err := roomscale.RunSimulation(context.Background(), config)
	if report != nil {
		for _, round := range report.Rounds {
			fmt.Printf("round=%02d added=%s removed=%s migrations=%d p99=%s\n",
				round.Round, round.AddedInstance, round.RemovedInstance, len(round.Migrations), round.P99)
		}
		if report.Consistency != nil {
			fmt.Printf("final hosts=%d placements=%d\n", report.Consistency.LiveHosts, report.Consistency.Placements)
		}
		fmt.Printf("commands=%d expected=%d migrations=%d p50=%s p99=%s max=%s limit=%s\n",
			report.TotalCommands, report.ExpectedCommands, len(report.Records),
			report.P50, report.P99, report.Max, config.P99Limit)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "SCALE_CHECK_FAILED: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("SCALE_CHECK_OK")
}
