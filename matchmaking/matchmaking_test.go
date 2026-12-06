package matchmaking

import (
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"sync"
	"testing"
	"time"
)

var fixedTime = time.Unix(1_700_000_000, 0).UTC()

func testConfig() Config {
	return Config{
		BaseRadius:        10,
		WidenStep:         10,
		WidenInterval:     time.Minute,
		MaxWidenings:      3,
		TierWidth:         100,
		DefaultMMR:        1500,
		UnratedBaseRadius: 50,
	}
}

func mustJoinAt(t *testing.T, p *Pool, id string, mmr float64, joinedAt time.Time) {
	t.Helper()
	if err := p.JoinAt(id, mmr, joinedAt); err != nil {
		t.Fatalf("JoinAt(%s): %v", id, err)
	}
}

func mustJoinUnratedAt(t *testing.T, p *Pool, id string, joinedAt time.Time) {
	t.Helper()
	if err := p.JoinUnratedAt(id, joinedAt); err != nil {
		t.Fatalf("JoinUnratedAt(%s): %v", id, err)
	}
}

func pairKey(a, b string) string {
	if a > b {
		a, b = b, a
	}
	return a + "~" + b
}

func pairSet(pairs []Pair) map[string]bool {
	got := make(map[string]bool, len(pairs))
	for _, pair := range pairs {
		got[pairKey(pair.A, pair.B)] = true
	}
	return got
}

func assertPairSet(t *testing.T, got []Pair, want ...string) {
	t.Helper()
	wantSet := make(map[string]bool, len(want)/2)
	for i := 0; i < len(want); i += 2 {
		wantSet[pairKey(want[i], want[i+1])] = true
	}
	if !reflect.DeepEqual(pairSet(got), wantSet) {
		t.Fatalf("pairs = %v, want %v", pairSet(got), wantSet)
	}
}

func TestMatch_EmptyPool(t *testing.T) {
	p := NewPool(testConfig())
	if pairs := p.MatchAt(fixedTime); pairs != nil {
		t.Fatalf("empty pool MatchAt = %v, want nil", pairs)
	}
	if p.Len() != 0 || len(p.Snapshot()) != 0 {
		t.Fatal("empty pool should stay empty")
	}
	if pairs := p.Match(); pairs != nil {
		t.Fatalf("Match on empty pool = %v, want nil", pairs)
	}
}

// Boundary: the widening count grows with waiting time and stops at the
// configured upper limit; the radius ceiling is enforced inclusively.
func TestMatch_ExpansionReachesUpperLimit(t *testing.T) {
	cfg := testConfig() // base 10 + level*10, interval 1m, cap 3 -> max radius 40
	p := NewPool(cfg)
	mustJoinAt(t, p, "veteran", 0, fixedTime)

	rounds := []struct {
		at   time.Time
		want int
	}{
		{fixedTime, 0},
		{fixedTime.Add(time.Minute), 1},
		{fixedTime.Add(2 * time.Minute), 2},
		{fixedTime.Add(3 * time.Minute), 3},
		{fixedTime.Add(45 * time.Minute), 3},
		{fixedTime.Add(2 * time.Hour), 3},
	}
	for _, round := range rounds {
		if pairs := p.MatchAt(round.at); len(pairs) != 0 {
			t.Fatalf("at %v: unexpected pairs %+v", round.at, pairs)
		}
		entry, ok := p.Entry("veteran")
		if !ok {
			t.Fatal("veteran row missing from table")
		}
		if entry.WideningCount != round.want {
			t.Fatalf("at %v: WideningCount = %d, want %d", round.at, entry.WideningCount, round.want)
		}
	}

	// Exactly at the ceiling: gap 40 == max radius 40 is still accepted.
	atCap := fixedTime.Add(45 * time.Minute)
	pAtCap := NewPool(cfg)
	mustJoinAt(t, pAtCap, "veteran", 0, fixedTime)
	mustJoinAt(t, pAtCap, "edge", 40, fixedTime)
	pairs := pAtCap.MatchAt(atCap)
	if len(pairs) != 1 {
		t.Fatalf("want 1 pair at radius ceiling, got %d: %+v", len(pairs), pairs)
	}
	pair := pairs[0]
	if pair.Gap != 40 || pair.RadiusA != 40 || pair.RadiusB != 40 ||
		pair.WideningA != 3 || pair.WideningB != 3 {
		t.Fatalf("unexpected ceiling pair: %+v", pair)
	}
	if pAtCap.Len() != 0 {
		t.Fatalf("matched players must leave the table, len=%d", pAtCap.Len())
	}

	// One MMR beyond the ceiling must not match, and counts stay capped.
	pBeyond := NewPool(cfg)
	mustJoinAt(t, pBeyond, "veteran", 0, fixedTime)
	mustJoinAt(t, pBeyond, "beyond", 41, fixedTime)
	if pairs := pBeyond.MatchAt(atCap); len(pairs) != 0 {
		t.Fatalf("want no pair beyond radius ceiling, got %+v", pairs)
	}
	if pBeyond.Len() != 2 {
		t.Fatalf("unmatched players must remain, len=%d", pBeyond.Len())
	}
	for _, id := range []string{"veteran", "beyond"} {
		entry, _ := pBeyond.Entry(id)
		if entry.WideningCount != 3 {
			t.Fatalf("%s WideningCount = %d, want 3 (capped)", id, entry.WideningCount)
		}
	}

	// The exported level helper agrees with the table updates and clamps
	// future-dated joins to zero.
	if got := WideningLevel(cfg, fixedTime.Add(time.Hour), fixedTime); got != 0 {
		t.Fatalf("future join level = %d, want 0", got)
	}
	if got := WideningLevel(cfg, fixedTime, fixedTime.Add(10*time.Minute)); got != 3 {
		t.Fatalf("capped level = %d, want 3", got)
	}
}

// Boundary: players entering at the same instant are ordered deterministically
// and paired by MMR proximity regardless of join call order.
func TestMatch_SimultaneousJoin(t *testing.T) {
	cfg := testConfig()
	cfg.BaseRadius = 1000

	rows := []struct {
		id  string
		mmr float64
	}{
		{"d", 30}, {"b", 10}, {"a", 0}, {"c", 20},
	}
	want := []string{"a", "b", "c", "d"}

	for rep := 0; rep < 8; rep++ {
		p := NewPool(cfg)
		for i := range rows {
			row := rows[(i+rep)%len(rows)]
			mustJoinAt(t, p, row.id, row.mmr, fixedTime)
		}
		pairs := p.MatchAt(fixedTime)
		assertPairSet(t, pairs, want...)
		if p.Len() != 0 {
			t.Fatalf("rep %d: all players should match, len=%d", rep, p.Len())
		}
	}

	// Equal MMR and equal join time: ID tie-break gives a stable pairing and
	// leaves exactly one player waiting.
	pTie := NewPool(cfg)
	for _, id := range []string{"c", "a", "b"} {
		mustJoinAt(t, pTie, id, 50, fixedTime)
	}
	pairs := pTie.MatchAt(fixedTime)
	if len(pairs) != 1 || pairs[0].A != "a" || pairs[0].B != "b" {
		t.Fatalf("equal-MMR simultaneous pairing = %+v, want a-b", pairs)
	}
	if remaining := pTie.Snapshot(); len(remaining) != 1 || remaining[0].ID != "c" {
		t.Fatalf("remaining rows = %+v, want c", remaining)
	}

	// A large simultaneous batch pairs every adjacent MMR slot exactly once.
	const batch = 1000
	pBatch := NewPool(cfg)
	for i := 0; i < batch; i++ {
		mustJoinAt(t, pBatch, fmt.Sprintf("p%04d", i), float64(i)*10, fixedTime)
	}
	batchPairs := pBatch.MatchAt(fixedTime)
	if len(batchPairs) != batch/2 {
		t.Fatalf("batch pairs = %d, want %d", len(batchPairs), batch/2)
	}
	batchSet := pairSet(batchPairs)
	for i := 0; i < batch; i += 2 {
		key := pairKey(fmt.Sprintf("p%04d", i), fmt.Sprintf("p%04d", i+1))
		if !batchSet[key] {
			t.Fatalf("batch missing adjacent pair %s; got %d pairs", key, len(batchPairs))
		}
	}
	if pBatch.Len() != 0 {
		t.Fatalf("batch remaining = %d", pBatch.Len())
	}
}

// Boundary: players with missing MMR are tracked in the table with a
// provisional rating, match among themselves and with rated players, and
// keep receiving widening updates.
func TestMatch_MissingMMR(t *testing.T) {
	cfg := testConfig()
	cfg.BaseRadius = 10
	cfg.WidenStep = 10
	cfg.DefaultMMR = 1500
	cfg.UnratedBaseRadius = 50

	t.Run("two unrated match on provisional center", func(t *testing.T) {
		p := NewPool(cfg)
		mustJoinUnratedAt(t, p, "u1", fixedTime)
		mustJoinUnratedAt(t, p, "u2", fixedTime)
		pairs := p.MatchAt(fixedTime)
		if len(pairs) != 1 {
			t.Fatalf("pairs = %+v, want 1", pairs)
		}
		pair := pairs[0]
		assertPairSet(t, pairs, "u1", "u2")
		if pair.MMRA != cfg.DefaultMMR || pair.MMRB != cfg.DefaultMMR || !pair.SameTier {
			t.Fatalf("unrated pair fields wrong: %+v", pair)
		}
	})

	t.Run("unrated matches rated player at provisional MMR", func(t *testing.T) {
		p := NewPool(cfg)
		mustJoinUnratedAt(t, p, "u", fixedTime)
		mustJoinAt(t, p, "r", 1500, fixedTime)
		pairs := p.MatchAt(fixedTime)
		assertPairSet(t, pairs, "r", "u")
	})

	t.Run("unrated far from rated waits and widens", func(t *testing.T) {
		p := NewPool(cfg)
		mustJoinUnratedAt(t, p, "u", fixedTime)
		mustJoinAt(t, p, "far", 2000, fixedTime)
		if pairs := p.MatchAt(fixedTime); len(pairs) != 0 {
			t.Fatalf("unexpected pairs: %+v", pairs)
		}
		unrated, ok := p.Entry("u")
		if !ok {
			t.Fatal("unrated row missing")
		}
		if unrated.HasMMR || unrated.MMR != cfg.DefaultMMR {
			t.Fatalf("unrated row = %+v, want HasMMR=false MMR=%v", unrated, cfg.DefaultMMR)
		}
		p.MatchAt(fixedTime.Add(2 * time.Minute))
		unrated, _ = p.Entry("u")
		rated, _ := p.Entry("far")
		if unrated.WideningCount != 2 || rated.WideningCount != 2 {
			t.Fatalf("counts unrated=%d rated=%d, want 2/2", unrated.WideningCount, rated.WideningCount)
		}
		if p.Len() != 2 {
			t.Fatalf("both players should remain, len=%d", p.Len())
		}
	})

	t.Run("join validation and duplicate ids", func(t *testing.T) {
		p := NewPool(cfg)
		if err := p.Join("", 100); !errors.Is(err, ErrEmptyID) {
			t.Fatalf("Join empty id error = %v, want ErrEmptyID", err)
		}
		if err := p.JoinUnrated(""); !errors.Is(err, ErrEmptyID) {
			t.Fatalf("JoinUnrated empty id error = %v, want ErrEmptyID", err)
		}
		if err := p.Join("x", 100); err != nil {
			t.Fatal(err)
		}
		if err := p.Join("x", 200); !errors.Is(err, ErrAlreadyInPool) {
			t.Fatalf("duplicate Join error = %v, want ErrAlreadyInPool", err)
		}
		if err := p.JoinUnrated("x"); !errors.Is(err, ErrAlreadyInPool) {
			t.Fatalf("duplicate JoinUnrated error = %v, want ErrAlreadyInPool", err)
		}
	})
}

// Boundary: cancellation removes the table row immediately, cancelled players
// never match, unknown cancels are safe, and re-joining resets the row.
func TestMatch_Cancel(t *testing.T) {
	cfg := testConfig()
	cfg.BaseRadius = 200
	p := NewPool(cfg)
	mustJoinAt(t, p, "a", 0, fixedTime)
	mustJoinAt(t, p, "b", 1, fixedTime)
	mustJoinAt(t, p, "c", 100, fixedTime)

	if !p.Cancel("b") {
		t.Fatal("Cancel(\"b\") = false, want true")
	}
	if p.Cancel("b") {
		t.Fatal("second Cancel(\"b\") = true, want false")
	}
	if p.Cancel("ghost") {
		t.Fatal("Cancel(unknown) = true, want false")
	}
	if p.Len() != 2 {
		t.Fatalf("Len after cancel = %d, want 2", p.Len())
	}
	rows := p.Snapshot()
	if len(rows) != 2 || rows[0].ID != "a" || rows[1].ID != "c" {
		t.Fatalf("Snapshot after cancel = %+v, want [a c]", rows)
	}
	if _, ok := p.Entry("b"); ok {
		t.Fatal("cancelled row still accessible")
	}

	pairs := p.MatchAt(fixedTime)
	assertPairSet(t, pairs, "a", "c")
	for _, pair := range pairs {
		if pair.A == "b" || pair.B == "b" {
			t.Fatalf("cancelled player b appeared in pair %+v", pair)
		}
	}
	if p.Len() != 0 {
		t.Fatalf("Len after match = %d, want 0", p.Len())
	}

	if err := p.JoinAt("b", 1, fixedTime); err != nil {
		t.Fatalf("re-join cancelled id: %v", err)
	}
	row, ok := p.Entry("b")
	if !ok || row.WideningCount != 0 || !row.HasMMR || row.MMR != 1 {
		t.Fatalf("re-joined row = %+v ok=%v, want fresh rated row", row, ok)
	}
}

// Fairness headline: a high-segment player with no same-tier peer cannot be
// matched while the window is tight, but the stepwise expansion eventually
// bridges the gap to the low segment.
func TestMatch_WaitExpansionBridgesSegments(t *testing.T) {
	cfg := Config{
		BaseRadius:        50,
		WidenStep:         250,
		WidenInterval:     time.Minute,
		MaxWidenings:      10,
		TierWidth:         100,
		DefaultMMR:        1500,
		UnratedBaseRadius: 250,
	}

	p := NewPool(cfg)
	mustJoinAt(t, p, "high", 3000, fixedTime)
	mustJoinAt(t, p, "low", 1000, fixedTime)

	if pairs := p.MatchAt(fixedTime); len(pairs) != 0 {
		t.Fatalf("fresh tight window must not bridge 2000 MMR gap: %+v", pairs)
	}
	pairs := p.MatchAt(fixedTime.Add(8 * time.Minute))
	if len(pairs) != 1 {
		t.Fatalf("expanded round should produce one pair, got %+v", pairs)
	}
	pair := pairs[0]
	assertPairSet(t, pairs, "high", "low")
	if pair.Gap != 2000 || pair.WideningA != 8 || pair.WideningB != 8 ||
		pair.RadiusA != 2050 || pair.RadiusB != 2050 {
		t.Fatalf("expanded pair fields wrong: %+v", pair)
	}
}

// Same-segment priority: within the expanded window the closest MMR candidate
// wins, so a waiting high player picks a nearby mid-segment player over a
// far low-segment one.
func TestMatch_ClosestCandidateAndSameTier(t *testing.T) {
	cfg := testConfig()
	cfg.BaseRadius = 60
	p := NewPool(cfg)
	mustJoinAt(t, p, "a", 1000, fixedTime)
	mustJoinAt(t, p, "b", 1040, fixedTime)
	mustJoinAt(t, p, "c", 1100, fixedTime)
	pairs := p.MatchAt(fixedTime)
	assertPairSet(t, pairs, "a", "b")
	if len(pairs) == 1 && !pairs[0].SameTier {
		t.Fatalf("a(1000) and b(1040) are same 100-MMR tier but SameTier=false: %+v", pairs[0])
	}
	if remaining := p.Snapshot(); len(remaining) != 1 || remaining[0].ID != "c" {
		t.Fatalf("expected c to remain, got %+v", remaining)
	}

	// Asymmetric waiting: the old high player's wide window reaches both a
	// near and a far candidate; the near (closer segment) must be chosen.
	expand := Config{
		BaseRadius:        50,
		WidenStep:         250,
		WidenInterval:     time.Minute,
		MaxWidenings:      10,
		TierWidth:         100,
		DefaultMMR:        1500,
		UnratedBaseRadius: 250,
	}
	p2 := NewPool(expand)
	now := fixedTime.Add(8 * time.Minute)
	mustJoinAt(t, p2, "high", 3000, fixedTime)
	mustJoinAt(t, p2, "near", 2500, now)
	mustJoinAt(t, p2, "far", 1000, now)
	pairs2 := p2.MatchAt(now)
	assertPairSet(t, pairs2, "near", "high")
	if len(pairs2) != 1 {
		t.Fatalf("want exactly one pair, got %+v", pairs2)
	}
	pair := pairs2[0]
	if pair.A != "near" || pair.B != "high" || pair.WideningA != 0 || pair.WideningB != 8 {
		t.Fatalf("asymmetric expansion pair wrong: %+v", pair)
	}
	if remaining := p2.Snapshot(); len(remaining) != 1 || remaining[0].ID != "far" {
		t.Fatalf("far candidate should remain, got %+v", remaining)
	}
}

// Randomized invariant checks over many small pools and policies.
func TestMatch_RandomizedInvariants(t *testing.T) {
	rng := rand.New(rand.NewSource(72103))
	for iteration := 0; iteration < 300; iteration++ {
		cfg := Config{
			BaseRadius:        rng.Float64()*200 + 1,
			WidenStep:         rng.Float64() * 50,
			WidenInterval:     time.Duration(1+rng.Intn(5)) * time.Minute,
			MaxWidenings:      rng.Intn(6),
			TierWidth:         100,
			DefaultMMR:        1500,
			UnratedBaseRadius: rng.Float64()*200 + 1,
		}
		n := 1 + rng.Intn(60)
		p := NewPool(cfg)
		now := fixedTime
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("p%03d", i)
			joined := fixedTime.Add(-time.Duration(rng.Intn(120)) * time.Minute)
			if rng.Float64() < 0.1 {
				mustJoinUnratedAt(t, p, id, joined)
			} else {
				mustJoinAt(t, p, id, rng.Float64()*3000, joined)
			}
		}

		pairs := p.MatchAt(now)
		used := make(map[string]int)
		for _, pair := range pairs {
			used[pair.A]++
			used[pair.B]++
			if pair.Gap > pair.RadiusA && pair.Gap > pair.RadiusB {
				t.Fatalf("iter %d: pair %+v gap exceeds both radii", iteration, pair)
			}
		}
		for id, count := range used {
			if count != 1 {
				t.Fatalf("iter %d: player %s matched %d times", iteration, id, count)
			}
		}
		if want := n - len(used); p.Len() != want {
			t.Fatalf("iter %d: Len = %d, want %d", iteration, p.Len(), want)
		}
		for _, row := range p.Snapshot() {
			if _, matched := used[row.ID]; matched {
				t.Fatalf("iter %d: matched player %s still in table", iteration, row.ID)
			}
			wantLevel := WideningLevel(cfg, row.JoinedAt, now)
			if row.WideningCount != wantLevel {
				t.Fatalf("iter %d: %s count = %d, want %d", iteration, row.ID, row.WideningCount, wantLevel)
			}
		}
	}
}

// Differential check: the linked-list sweep must produce the same pairing as
// a straightforward O(n^2) nearest-alive scan implementing the same rule.
func TestMatch_DifferentialAgainstNaive(t *testing.T) {
	rng := rand.New(rand.NewSource(424242))
	for iteration := 0; iteration < 100; iteration++ {
		cfg := Config{
			BaseRadius:        rng.Float64()*300 + 10,
			WidenStep:         rng.Float64() * 80,
			WidenInterval:     time.Duration(1+rng.Intn(4)) * time.Minute,
			MaxWidenings:      rng.Intn(5),
			TierWidth:         100,
			DefaultMMR:        1500,
			UnratedBaseRadius: rng.Float64()*150 + 10,
		}
		n := 2 + rng.Intn(50)
		p := NewPool(cfg)
		entries := make([]*Entry, 0, n)
		now := fixedTime
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("e%03d", i)
			joined := fixedTime.Add(-time.Duration(rng.Intn(90)) * time.Minute)
			mmr := rng.Float64() * 2000
			if rng.Float64() < 0.15 {
				mustJoinUnratedAt(t, p, id, joined)
				entries = append(entries, p.table[id])
			} else {
				mustJoinAt(t, p, id, mmr, joined)
				entries = append(entries, p.table[id])
			}
		}

		want := naivePairSet(entries, cfg, now)
		got := pairSet(p.MatchAt(now))
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("iter %d: linked pairs = %v, naive = %v", iteration, got, want)
		}
	}
}

func naivePairSet(entries []*Entry, cfg Config, now time.Time) map[string]bool {
	for _, entry := range entries {
		entry.WideningCount = wideningLevel(cfg.normalized(), entry.JoinedAt, now)
	}
	ordered := make([]*Entry, len(entries))
	copy(ordered, entries)
	sortEntriesByMMR(ordered)

	n := len(ordered)
	alive := make([]bool, n)
	radii := make([]float64, n)
	for i, entry := range ordered {
		alive[i] = true
		radii[i] = radiusOf(cfg.normalized(), entry)
	}

	pairs := make([]Pair, 0, n/2)
	for i := 0; i < n; i++ {
		if !alive[i] {
			continue
		}
		left := -1
		for j := i - 1; j >= 0; j-- {
			if alive[j] {
				left = j
				break
			}
		}
		right := -1
		for j := i + 1; j < n; j++ {
			if alive[j] {
				right = j
				break
			}
		}

		best := -1
		var bestEntry *Entry
		bestGap := 0.0
		if left >= 0 {
			gap := ordered[i].MMR - ordered[left].MMR
			if gap <= radii[i] && preferCandidate(gap, ordered[left], bestGap, bestEntry) {
				best, bestEntry, bestGap = left, ordered[left], gap
			}
		}
		if right >= 0 {
			gap := ordered[right].MMR - ordered[i].MMR
			if gap <= radii[i] && preferCandidate(gap, ordered[right], bestGap, bestEntry) {
				best, bestEntry, bestGap = right, ordered[right], gap
			}
		}
		if best < 0 {
			continue
		}
		alive[i] = false
		alive[best] = false
		low, high := i, best
		if low > high {
			low, high = high, low
		}
		pairs = append(pairs, Pair{A: ordered[low].ID, B: ordered[high].ID})
	}
	return pairSet(pairs)
}

func sortEntriesByMMR(entries []*Entry) {
	for i := 1; i < len(entries); i++ {
		for j := i; j > 0 && compareEntriesByMMR(entries[j-1], entries[j]) > 0; j-- {
			entries[j-1], entries[j] = entries[j], entries[j-1]
		}
	}
}

// The pool must be safe for concurrent Join/Cancel/Match/Snapshot use.
func TestPool_Concurrent(t *testing.T) {
	p := NewPool(testConfig())
	var wg sync.WaitGroup
	for goroutine := 0; goroutine < 8; goroutine++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				id := fmt.Sprintf("g%d-p%d", g, i)
				_ = p.JoinAt(id, float64((g*200+i)%3000), fixedTime)
				if i%3 == 0 {
					_ = p.Cancel(id)
				}
				_ = p.MatchAt(fixedTime)
				_ = p.Snapshot()
			}
		}(goroutine)
	}
	wg.Wait()
	if err := p.JoinAt("final", 1000, fixedTime); err != nil {
		t.Fatalf("pool unusable after concurrent run: %v", err)
	}
}

func TestWithClock(t *testing.T) {
	clock := time.Unix(1_800_000_000, 0)
	p := NewPool(testConfig(), WithClock(func() time.Time { return clock }))
	if err := p.Join("clocked", 100); err != nil {
		t.Fatal(err)
	}
	entry, ok := p.Entry("clocked")
	if !ok || !entry.JoinedAt.Equal(clock) {
		t.Fatalf("Join did not use injected clock: %+v ok=%v", entry, ok)
	}
	clock = clock.Add(2 * time.Minute)
	pairs := p.Match()
	if len(pairs) != 0 {
		t.Fatalf("single player cannot pair: %+v", pairs)
	}
	entry, _ = p.Entry("clocked")
	if entry.WideningCount != 2 {
		t.Fatalf("Match did not use injected clock: count=%d want 2", entry.WideningCount)
	}
}
