package matchmaking

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestExactBalance(t *testing.T) {
	players := makePlayers([]int64{1, 1, 2, 2, 3, 3, 4, 4, 5, 5})
	matches, unmatched, err := MatchPlayers(players, Config{
		TeamSize:           5,
		MaxScoreDifference: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(unmatched) != 0 {
		t.Fatalf("unmatched = %d, want 0", len(unmatched))
	}
	if len(matches) != 1 {
		t.Fatalf("matches = %d, want 1", len(matches))
	}
	if got := matches[0].ScoreDifference; got != 0 {
		t.Fatalf("ScoreDifference = %d, want 0", got)
	}
}

func TestThresholdFallback(t *testing.T) {
	// The serpentine split of this group is not exact. The fallback must find
	// the zero-difference partition.
	players := makePlayers([]int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 10})
	matches, _, err := MatchPlayers(players, Config{
		TeamSize:           5,
		MaxScoreDifference: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := matches[0].ScoreDifference; got != 0 {
		t.Fatalf("ScoreDifference = %d, want 0", got)
	}
}

func TestLopsidedRatio(t *testing.T) {
	const (
		playerCount    = 10_000
		maxScoreDiff   = int64(100)
		maxLopsidedPct = 5.0
	)

	rng := rand.New(rand.NewSource(73029))
	players := make([]Player, playerCount)
	for i := range players {
		players[i] = Player{
			ID:    PlayerID(i + 1),
			Score: 1000 + int64(rng.NormFloat64()*250),
		}
	}
	// Queue order is arrival order. The old matcher paired consecutive
	// arrivals, so a shuffled queue reproduces the 5-high-vs-5-low problem.
	rng.Shuffle(len(players), func(i, j int) {
		players[i], players[j] = players[j], players[i]
	})

	legacy := legacyQueueOrderMatches(players, DefaultTeamSize)
	legacyLopsided := countLopsided(legacy, maxScoreDiff)

	cfg := Config{
		TeamSize:           DefaultTeamSize,
		MaxScoreDifference: maxScoreDiff,
	}
	matches, unmatched, err := MatchPlayers(players, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(unmatched) != 0 {
		t.Fatalf("unmatched = %d, want 0", len(unmatched))
	}

	newLopsided := countLopsided(matches, maxScoreDiff)
	legacyPct := 100 * float64(legacyLopsided) / float64(len(legacy))
	newPct := 100 * float64(newLopsided) / float64(len(matches))
	if legacyPct <= 40 {
		t.Fatalf("legacy lopsided ratio = %.2f%%, want > 40%% to reproduce the bug", legacyPct)
	}
	if newPct >= maxLopsidedPct {
		t.Fatalf("new lopsided ratio = %.2f%%, want < %.2f%%", newPct, maxLopsidedPct)
	}
	t.Logf("lopsided ratio: legacy %.2f%%, balanced %.2f%%", legacyPct, newPct)
}

func TestBimodalLopsidedRatio(t *testing.T) {
	const (
		playerCount        = 10_000
		highScorePlayers   = 3_005
		maxScoreDifference = int64(100)
	)

	rng := rand.New(rand.NewSource(73030))
	players := make([]Player, playerCount)
	for i := range players {
		score := int64(200 + rng.Intn(100))
		if i < highScorePlayers {
			score = int64(2500 + rng.Intn(1000))
		}
		players[i] = Player{ID: PlayerID(i + 1), Score: score}
	}
	rng.Shuffle(len(players), func(i, j int) {
		players[i], players[j] = players[j], players[i]
	})

	matches, _, err := MatchPlayers(players, Config{
		TeamSize:           DefaultTeamSize,
		MaxScoreDifference: maxScoreDifference,
	})
	if err != nil {
		t.Fatal(err)
	}
	lopsided := countLopsided(matches, maxScoreDifference)
	pct := 100 * float64(lopsided) / float64(len(matches))
	if pct >= 5 {
		t.Fatalf("lopsided ratio = %.2f%%, want < 5%%", pct)
	}
	t.Logf("bimodal lopsided ratio: %.2f%% (%d/%d)", pct, lopsided, len(matches))
}

func TestTenThousandLatencyBudget(t *testing.T) {
	players := benchmarkPlayers(10_000)
	start := time.Now()
	matches, _, err := MatchPlayers(players, DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("matching 10,000 players took %v, want <= 100ms", elapsed)
	}
	if got, want := len(matches), 1_000; got != want {
		t.Fatalf("matches = %d, want %d", got, want)
	}
}

func TestTenThousandPlayersAssignedExactlyOnce(t *testing.T) {
	pool, err := NewPool(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}

	const playerCount = 10_000
	players := make([]Player, playerCount)
	for i := range players {
		players[i] = Player{
			ID:    PlayerID(i + 1),
			Score: int64(i % 1000),
		}
	}

	var enqueueWG sync.WaitGroup
	const enqueueWorkers = 64
	for worker := 0; worker < enqueueWorkers; worker++ {
		enqueueWG.Add(1)
		go func(worker int) {
			defer enqueueWG.Done()
			for i := worker; i < playerCount; i += enqueueWorkers {
				if err := pool.Enqueue(players[i]); err != nil {
					t.Errorf("Enqueue(%d): %v", players[i].ID, err)
				}
			}
		}(worker)
	}
	enqueueWG.Wait()

	if got := pool.Len(); got != playerCount {
		t.Fatalf("pool.Len() = %d, want %d", got, playerCount)
	}

	var resultMu sync.Mutex
	var allMatches []Match
	var matchWG sync.WaitGroup
	const matchWorkers = 16
	for worker := 0; worker < matchWorkers; worker++ {
		matchWG.Add(1)
		go func() {
			defer matchWG.Done()
			matches := pool.MatchNow()
			resultMu.Lock()
			allMatches = append(allMatches, matches...)
			resultMu.Unlock()
		}()
	}
	matchWG.Wait()

	if got, want := len(allMatches), playerCount/(2*DefaultTeamSize); got != want {
		t.Fatalf("matches = %d, want %d", got, want)
	}
	if got := pool.Len(); got != 0 {
		t.Fatalf("pool.Len() after matching = %d, want 0", got)
	}

	seen := make(map[PlayerID]int, playerCount)
	for _, match := range allMatches {
		if len(match.TeamA) != DefaultTeamSize || len(match.TeamB) != DefaultTeamSize {
			t.Fatalf("team sizes = %d/%d, want %d/%d",
				len(match.TeamA), len(match.TeamB), DefaultTeamSize, DefaultTeamSize)
		}
		for _, player := range match.TeamA {
			seen[player.ID]++
		}
		for _, player := range match.TeamB {
			seen[player.ID]++
		}
	}
	if len(seen) != playerCount {
		t.Fatalf("assigned players = %d, want %d", len(seen), playerCount)
	}
	for id, count := range seen {
		if count != 1 {
			t.Fatalf("player %d assigned %d times, want 1", id, count)
		}
	}

	stats := pool.Stats()
	if stats.Matches != len(allMatches) {
		t.Fatalf("stats.Matches = %d, want %d", stats.Matches, len(allMatches))
	}
	if stats.MatchedPlayers != playerCount {
		t.Fatalf("stats.MatchedPlayers = %d, want %d", stats.MatchedPlayers, playerCount)
	}
	if stats.WaitingPlayers != 0 {
		t.Fatalf("stats.WaitingPlayers = %d, want 0", stats.WaitingPlayers)
	}
}

func TestRunDrainsTenThousandWithoutDeadlock(t *testing.T) {
	pool, err := NewPool(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	const playerCount = 10_000
	for i := 0; i < playerCount; i++ {
		if err := pool.Enqueue(Player{ID: PlayerID(i + 1), Score: int64(i % 1000)}); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	done := make(chan struct{})
	var once sync.Once
	var matches atomic.Int64
	go pool.Run(ctx, time.Millisecond, func(Match) {
		if matches.Add(1) == int64(playerCount/(2*DefaultTeamSize)) {
			once.Do(func() { close(done) })
		}
	})

	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("timed out after %d matches; matcher deadlocked", matches.Load())
	}
}

func TestDuplicateIDsRejectedConcurrently(t *testing.T) {
	pool, err := NewPool(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}

	const workers = 128
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := pool.Enqueue(Player{ID: 42, Score: 100}); err == nil {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()

	if got := accepted.Load(); got != 1 {
		t.Fatalf("accepted duplicate enqueues = %d, want 1", got)
	}
	if got := pool.Len(); got != 1 {
		t.Fatalf("pool.Len() = %d, want 1", got)
	}
}

func TestIncompleteTailRemainsQueued(t *testing.T) {
	pool, err := NewPool(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10*(2*DefaultTeamSize)+9; i++ {
		if err := pool.Enqueue(Player{ID: PlayerID(i + 1), Score: int64(i)}); err != nil {
			t.Fatal(err)
		}
	}

	matches := pool.MatchNow()
	if got, want := len(matches), 10; got != want {
		t.Fatalf("matches = %d, want %d", got, want)
	}
	if got := pool.Len(); got != 9 {
		t.Fatalf("pool.Len() = %d, want 9", got)
	}
}

func makePlayers(scores []int64) []Player {
	players := make([]Player, len(scores))
	for i, score := range scores {
		players[i] = Player{ID: PlayerID(i + 1), Score: score}
	}
	return players
}

func legacyQueueOrderMatches(players []Player, teamSize int) []Match {
	size := teamSize * 2
	matches := make([]Match, 0, len(players)/size)
	for len(players) >= size {
		teamA := append([]Player(nil), players[:teamSize]...)
		teamB := append([]Player(nil), players[teamSize:size]...)
		var sumA, sumB int64
		for _, player := range teamA {
			sumA += player.Score
		}
		for _, player := range teamB {
			sumB += player.Score
		}
		diff := sumA - sumB
		if diff < 0 {
			diff = -diff
		}
		matches = append(matches, Match{
			TeamA:           teamA,
			TeamB:           teamB,
			TeamAScore:      sumA,
			TeamBScore:      sumB,
			ScoreDifference: diff,
		})
		players = players[size:]
	}
	return matches
}

func countLopsided(matches []Match, max int64) int {
	n := 0
	for _, match := range matches {
		if match.Lopsided(max) {
			n++
		}
	}
	return n
}

func BenchmarkMatchPlayers10K(b *testing.B) {
	players := benchmarkPlayers(10_000)
	cfg := DefaultConfig()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := MatchPlayers(players, cfg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMatchPlayers10KExact(b *testing.B) {
	players := benchmarkPlayers(10_000)
	cfg := DefaultConfig()
	cfg.MaxScoreDifference = 0
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := MatchPlayers(players, cfg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSortedSerpentineBaseline10K(b *testing.B) {
	players := benchmarkPlayers(10_000)
	cfg := DefaultConfig()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchmarkSortedSerpentine(players, cfg)
	}
}

func benchmarkPlayers(n int) []Player {
	rng := rand.New(rand.NewSource(73029))
	players := make([]Player, n)
	for i := range players {
		players[i] = Player{
			ID:    PlayerID(i + 1),
			Score: 1000 + int64(rng.NormFloat64()*250),
		}
	}
	return players
}

// benchmarkSortedSerpentine is the score-ordered, serpentine-only matcher.
// It is the fast path of MatchPlayers without the threshold fallback.
func benchmarkSortedSerpentine(players []Player, cfg Config) []Match {
	ordered := append([]Player(nil), players...)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].Score != ordered[j].Score {
			return ordered[i].Score < ordered[j].Score
		}
		return ordered[i].ID < ordered[j].ID
	})
	size := cfg.matchSize()
	matches := make([]Match, 0, len(ordered)/size)
	for len(ordered) >= size {
		choice := serpentineChoice(ordered[:size], cfg.TeamSize)
		matches = append(matches, choice.makeMatch(ordered[:size]))
		ordered = ordered[size:]
	}
	return matches
}

func ExampleMatchPlayers() {
	players := []Player{
		{ID: 1, Score: 100},
		{ID: 2, Score: 101},
		{ID: 3, Score: 102},
		{ID: 4, Score: 103},
		{ID: 5, Score: 104},
		{ID: 6, Score: 105},
		{ID: 7, Score: 106},
		{ID: 8, Score: 107},
		{ID: 9, Score: 108},
		{ID: 10, Score: 109},
	}
	matches, _, _ := MatchPlayers(players, Config{
		TeamSize:           5,
		MaxScoreDifference: 1,
	})
	fmt.Println(len(matches), matches[0].ScoreDifference)
	// Output: 1 1
}
