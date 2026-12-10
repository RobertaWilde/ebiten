package matchmaking_test

import (
	"fmt"
	"time"

	"github.com/hajimehoshi/ebiten/v2/matchmaking"
)

func ExampleMatchmaker_MatchAt() {
	cfg := matchmaking.DefaultConfig()
	cfg.Budget.MaxMatchesPerTick = 1
	cfg.Budget.MaxComparisonsPerTick = 100

	matcher, err := matchmaking.New(cfg)
	if err != nil {
		panic(err)
	}

	base := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	if err := matcher.Add(matchmaking.Player{ID: "player-low", Tier: 0, Rating: 1000, JoinedAt: base}); err != nil {
		panic(err)
	}
	if err := matcher.Add(matchmaking.Player{ID: "player-high", Tier: 0, Rating: 1020, JoinedAt: base}); err != nil {
		panic(err)
	}

	result, err := matcher.MatchAt(base.Add(time.Second))
	if err != nil {
		panic(err)
	}

	fmt.Println(result.Matches[0].DecisiveRule)
	fmt.Println(len(result.Matches[0].Players))
	// Output:
	// segment_equity
	// 2
}
