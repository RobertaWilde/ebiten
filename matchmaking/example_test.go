package matchmaking_test

import (
	"fmt"
	"time"

	"github.com/hajimehoshi/ebiten/v2/matchmaking"
)

// ExamplePool_MatchAt shows the basic join-and-match flow and how the
// WideningCount column is updated by each round.
func ExamplePool_MatchAt() {
	pool := matchmaking.NewPool(matchmaking.DefaultConfig())
	joinedAt := time.Unix(1_700_000_000, 0).UTC()

	if err := pool.JoinAt("alice", 1200, joinedAt); err != nil {
		panic(err)
	}
	if err := pool.JoinAt("bob", 1240, joinedAt); err != nil {
		panic(err)
	}

	pairs := pool.MatchAt(joinedAt)
	fmt.Println(len(pairs))
	fmt.Println(pairs[0].A, pairs[0].B, pairs[0].SameTier)

	// Output:
	// 1
	// alice bob true
}

// ExamplePool_MatchAt_expansion shows a high-rated player being unmatched while the
// initial window is tight and then matched after the window expands with
// waiting time.
func ExamplePool_MatchAt_expansion() {
	cfg := matchmaking.Config{
		BaseRadius:    50,
		WidenStep:     250,
		WidenInterval: time.Minute,
		MaxWidenings:  10,
		TierWidth:     100,
	}
	pool := matchmaking.NewPool(cfg)
	joinedAt := time.Unix(1_700_000_000, 0).UTC()
	_ = pool.JoinAt("high", 3000, joinedAt)
	_ = pool.JoinAt("low", 1000, joinedAt)

	fmt.Println("fresh:", len(pool.MatchAt(joinedAt)))

	afterEightMinutes := joinedAt.Add(8 * time.Minute)
	pairs := pool.MatchAt(afterEightMinutes)
	fmt.Println("expanded:", len(pairs), pairs[0].WideningA)

	// Output:
	// fresh: 0
	// expanded: 1 8
}
