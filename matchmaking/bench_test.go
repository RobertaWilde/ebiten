package matchmaking

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"
	"time"
)

// benchConfig is the production-like progressive expansion policy used by the
// performance gate and benchmark.
func benchConfig() Config {
	return Config{
		BaseRadius:        50,
		WidenStep:         100,
		WidenInterval:     time.Minute,
		MaxWidenings:      20,
		TierWidth:         100,
		DefaultMMR:        1500,
		UnratedBaseRadius: 250,
	}
}

const benchBaseUnix = 1_800_000_000

// newLargePool builds a pool of n players with a bell-shaped MMR spread around
// 1500, join times spread over the preceding hour (so widening levels vary),
// and about 5% unrated players. The returned time is the round timestamp.
func newLargePool(n int, seed int64) (*Pool, time.Time) {
	now := time.Unix(benchBaseUnix, 0).UTC()
	p := NewPool(benchConfig())
	rng := rand.New(rand.NewSource(seed))
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("player-%07d", i)
		joinedAt := now.Add(-time.Duration(rng.Int63n(3600)) * time.Second)
		if rng.Float64() < 0.05 {
			if err := p.JoinUnratedAt(id, joinedAt); err != nil {
				panic(err)
			}
			continue
		}
		mmr := 1500 + rng.NormFloat64()*600
		if mmr < 0 {
			mmr = 0
		}
		if err := p.JoinAt(id, mmr, joinedAt); err != nil {
			panic(err)
		}
	}
	return p, now
}

// TestMatchRound_Performance100000 enforces the performance gate: one matching
// round over 100,000 waiting players must finish within 50 ms.
func TestMatchRound_Performance100000(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 100000-player performance gate in -short mode")
	}
	if raceDetectorEnabled {
		t.Skip("skipping the 50ms timing gate under -race instrumentation")
	}
	p, now := newLargePool(100_000, 72103)

	start := time.Now()
	pairs := p.MatchAt(now)
	elapsed := time.Since(start)

	t.Logf("MatchAt(100000 players): %v, pairs=%d, remaining=%d", elapsed, len(pairs), p.Len())
	if len(pairs) == 0 {
		t.Fatal("expected the large pool to produce matches")
	}
	if elapsed > 50*time.Millisecond {
		t.Fatalf("one matching round with 100000 players took %v, exceeds the 50ms budget", elapsed)
	}
}

// BenchmarkMatchRound_100000 measures a single round on a fresh 100,000-player
// pool per iteration; pool construction is excluded from the timed region.
//
// Run: go test -bench=BenchmarkMatchRound_100000 -benchmem -run=^$ ./matchmaking
func BenchmarkMatchRound_100000(b *testing.B) {
	const n = 100_000
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		p, now := newLargePool(n, 72103)
		b.StartTimer()
		pairs := p.MatchAt(now)
		b.StopTimer()
		if len(pairs) == 0 {
			b.Fatal("expected matches")
		}
		runtime.KeepAlive(pairs)
	}
}

// BenchmarkMatchRound_100000_SparseHighTier models the motivating scenario:
// 99,990 low/mid players plus 10 high-segment players whose join times are
// one hour old, exercising the expansion bridge path at scale.
func BenchmarkMatchRound_100000_SparseHighTier(b *testing.B) {
	const n = 100_000
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		now := time.Unix(benchBaseUnix, 0).UTC()
		p := NewPool(benchConfig())
		rng := rand.New(rand.NewSource(99))
		for i := 0; i < n-10; i++ {
			id := fmt.Sprintf("low-%07d", i)
			joinedAt := now.Add(-time.Duration(rng.Int63n(600)) * time.Second)
			mmr := 900 + rng.Float64()*700
			if err := p.JoinAt(id, mmr, joinedAt); err != nil {
				panic(err)
			}
		}
		for i := 0; i < 10; i++ {
			id := fmt.Sprintf("high-%02d", i)
			if err := p.JoinAt(id, 2900+float64(i)*10, now.Add(-time.Hour)); err != nil {
				panic(err)
			}
		}
		b.StartTimer()
		pairs := p.MatchAt(now)
		b.StopTimer()
		if len(pairs) == 0 {
			b.Fatal("expected matches")
		}
		runtime.KeepAlive(pairs)
	}
}
