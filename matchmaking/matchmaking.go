// Package matchmaking provides a server-side matching pool with wait-time
// MMR range expansion and same-segment priority.
//
// The pool keeps a table with one row per waiting player: the player ID,
// their MMR (or a provisional rating when MMR is missing), the time the
// player entered the pool, and the number of times the MMR window has been
// widened. Every matching round recomputes the widening level from the
// elapsed waiting time and writes it back to every table row.
//
// # Expansion policy
//
// For a player who has waited for d since JoinedAt, the widening level is
//
//	level = min(MaxWidenings, floor(d / WidenInterval))
//
// and the acceptable MMR radius is
//
//	radius = BaseRadius + level * WidenStep
//
// Players without an MMR use Config.DefaultMMR as their provisional center
// and Config.UnratedBaseRadius as their initial radius. The radius grows in
// discrete steps and stops at the upper bound
// BaseRadius + MaxWidenings*WidenStep.
//
// # Matching
//
// Each round sorts the waiting players by MMR (ties are broken by join time
// and then ID) and maintains the sorted order as a doubly linked list of
// still-unmatched players. Players are visited in MMR order; each still
// unmatched player inspects its nearest unmatched neighbours on both sides.
// The closest neighbour whose MMR distance is within the current player's
// expanded radius is paired with it; equal distances prefer the player who
// has waited longer. The nearest neighbour in MMR order is the closest
// possible candidate, so players in the same MMR segment are matched first,
// while a long-waiting player whose window has widened can bridge into
// adjacent segments. A round is O(n log n) time and O(n) memory; the
// linked-list pairing phase itself is O(n).
package matchmaking

import (
	"cmp"
	"errors"
	"math"
	"slices"
	"sync"
	"time"
)

var (
	// ErrEmptyID is returned when a player joins with an empty ID.
	ErrEmptyID = errors.New("matchmaking: player ID is empty")

	// ErrAlreadyInPool is returned when a player ID already occupies a row.
	ErrAlreadyInPool = errors.New("matchmaking: player already in the pool")
)

// Config tunes the expansion and segment policy of a Pool.
//
// The zero value is usable: it gives exact-MMR matching (BaseRadius 0), no
// widening step and a zero widening cap. Use DefaultConfig for the
// recommended progressive expansion schedule.
type Config struct {
	// BaseRadius is the initial maximum absolute MMR difference between a
	// rated player and a candidate.
	BaseRadius float64

	// WidenStep is the radius added after each WidenInterval of waiting.
	WidenStep float64

	// WidenInterval is the waiting duration per widening step. When it is
	// non-positive, the widening level is treated as immediately capped.
	WidenInterval time.Duration

	// MaxWidenings is the upper bound of the WideningCount table column and
	// therefore of the expanded radius.
	MaxWidenings int

	// TierWidth is the MMR width of one segment, used for Pair.SameTier.
	TierWidth float64

	// DefaultMMR is the provisional MMR center assigned to players that join
	// without an MMR.
	DefaultMMR float64

	// UnratedBaseRadius is the initial radius for players without an MMR.
	UnratedBaseRadius float64
}

// DefaultConfig returns the recommended policy: a 50-MMR initial window that
// widens by 100 MMR every minute, up to 20 widenings (a 2050-MMR radius at
// the cap), 100-MMR segments, and a 1500 provisional rating for unrated
// players.
func DefaultConfig() Config {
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

func (c Config) normalized() Config {
	if c.WidenInterval < 0 {
		c.WidenInterval = 0
	}
	if c.MaxWidenings < 0 {
		c.MaxWidenings = 0
	}
	if c.BaseRadius < 0 {
		c.BaseRadius = 0
	}
	if c.WidenStep < 0 {
		c.WidenStep = 0
	}
	if c.UnratedBaseRadius < 0 {
		c.UnratedBaseRadius = 0
	}
	if c.TierWidth <= 0 {
		c.TierWidth = 100
	}
	return c
}

// Entry is one row of the matching table: a player, their MMR, the time they
// entered the pool, and the number of times their MMR window has been
// widened.
//
// A missing MMR is represented by HasMMR == false; MMR then holds the
// provisional Config.DefaultMMR used for matching.
type Entry struct {
	// ID uniquely identifies the player in the pool.
	ID string

	// MMR is the effective rating used for ordering and distance checks.
	// For unrated players it is the provisional DefaultMMR.
	MMR float64

	// HasMMR reports whether MMR is a real rating rather than a provisional
	// value for a player that joined without an MMR.
	HasMMR bool

	// JoinedAt is the moment the player entered the pool.
	JoinedAt time.Time

	// WideningCount is the number of widening steps applied to the player's
	// window at the most recent matching round. It is refreshed on every
	// Match/MatchAt call and capped by Config.MaxWidenings.
	WideningCount int
}

// Pair is a matched pair of players.
type Pair struct {
	// A is the lower-MMR player and B the higher-MMR player. Ties are
	// ordered by join time and then ID.
	A string
	B string

	MMRA float64
	MMRB float64

	// Gap is |MMRA - MMRB|.
	Gap float64

	// RadiusA and RadiusB are the radii both players had at match time.
	RadiusA float64
	RadiusB float64

	// WideningA and WideningB are the widening counts at match time.
	WideningA int
	WideningB int

	// SameTier reports whether both players fall into the same TierWidth band.
	SameTier bool
}

// Option configures a Pool.
type Option func(*Pool)

// WithClock overrides the clock used by Join and Match. The default is
// time.Now. JoinAt and MatchAt accept explicit times and do not use the
// clock.
func WithClock(now func() time.Time) Option {
	return func(p *Pool) {
		if now != nil {
			p.now = now
		}
	}
}

// Pool is a thread-safe matching pool.
type Pool struct {
	cfg   Config
	now   func() time.Time
	mu    sync.Mutex
	table map[string]*Entry
}

// NewPool creates an empty pool governed by cfg. A zero Config gives
// exact-MMR matching without widening; DefaultConfig provides the progressive
// expansion schedule.
func NewPool(cfg Config, opts ...Option) *Pool {
	p := &Pool{
		cfg:   cfg.normalized(),
		now:   time.Now,
		table: make(map[string]*Entry),
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// Len returns the number of players currently waiting in the pool.
func (p *Pool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.table)
}

// Entry returns a copy of the table row for id.
func (p *Pool) Entry(id string) (Entry, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.table[id]
	if !ok {
		return Entry{}, false
	}
	return *e, true
}

// Snapshot returns copies of all table rows sorted by player ID.
func (p *Pool) Snapshot() []Entry {
	p.mu.Lock()
	defer p.mu.Unlock()
	rows := make([]Entry, 0, len(p.table))
	for _, e := range p.table {
		rows = append(rows, *e)
	}
	slices.SortFunc(rows, func(a, b Entry) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return rows
}

// Join adds a rated player, stamping the join time with the pool clock. It
// returns ErrEmptyID for an empty ID and ErrAlreadyInPool when the ID is
// already waiting.
func (p *Pool) Join(id string, mmr float64) error {
	return p.JoinAt(id, mmr, p.now())
}

// JoinAt adds a rated player with an explicit join time. A zero joinedAt is
// replaced by the pool clock.
func (p *Pool) JoinAt(id string, mmr float64, joinedAt time.Time) error {
	if id == "" {
		return ErrEmptyID
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, exists := p.table[id]; exists {
		return ErrAlreadyInPool
	}
	if joinedAt.IsZero() {
		joinedAt = p.now()
	}
	p.table[id] = &Entry{
		ID:       id,
		MMR:      mmr,
		HasMMR:   true,
		JoinedAt: joinedAt,
	}
	return nil
}

// JoinUnrated adds a player without an MMR, stamping the join time with the
// pool clock. The player is matched around Config.DefaultMMR with
// Config.UnratedBaseRadius as the initial radius.
func (p *Pool) JoinUnrated(id string) error {
	return p.JoinUnratedAt(id, p.now())
}

// JoinUnratedAt adds an unrated player with an explicit join time.
func (p *Pool) JoinUnratedAt(id string, joinedAt time.Time) error {
	if id == "" {
		return ErrEmptyID
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, exists := p.table[id]; exists {
		return ErrAlreadyInPool
	}
	if joinedAt.IsZero() {
		joinedAt = p.now()
	}
	p.table[id] = &Entry{
		ID:       id,
		MMR:      p.cfg.DefaultMMR,
		HasMMR:   false,
		JoinedAt: joinedAt,
	}
	return nil
}

// Cancel removes a player from the pool. It reports whether the player was
// present. Cancelling an unknown or already cancelled ID is a safe no-op.
func (p *Pool) Cancel(id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.table[id]
	delete(p.table, id)
	return ok
}

// Match runs one matching round at the pool clock's current time.
func (p *Pool) Match() []Pair {
	return p.MatchAt(p.now())
}

// MatchAt runs one matching round as if the current time were now.
//
// Every table row's WideningCount is recomputed from its waiting time and
// updated in place before pairing. Matched players are removed from the
// table; unmatched players remain with their refreshed counts. The returned
// pairs follow the deterministic MMR sweep order.
func (p *Pool) MatchAt(now time.Time) []Pair {
	p.mu.Lock()
	defer p.mu.Unlock()

	n := len(p.table)
	if n == 0 {
		return nil
	}

	players := make([]*Entry, 0, n)
	for _, entry := range p.table {
		entry.WideningCount = wideningLevel(p.cfg, entry.JoinedAt, now)
		players = append(players, entry)
	}

	slices.SortFunc(players, compareEntriesByMMR)

	radii := make([]float64, n)
	for i, entry := range players {
		radii[i] = radiusOf(p.cfg, entry)
	}

	// Doubly linked list over the MMR-sorted positions of still-unmatched
	// players. Removing a matched pair is O(1), and the neighbours of a
	// position are its closest remaining candidates on each MMR side.
	prev := make([]int, n)
	next := make([]int, n)
	alive := make([]bool, n)
	for i := 0; i < n; i++ {
		prev[i] = i - 1
		if i+1 < n {
			next[i] = i + 1
		} else {
			next[i] = -1
		}
		alive[i] = true
	}

	pairs := make([]Pair, 0, n/2)

	remove := func(index int) {
		left, right := prev[index], next[index]
		if left >= 0 {
			next[left] = right
		}
		if right >= 0 {
			prev[right] = left
		}
		alive[index] = false
		prev[index] = -1
		next[index] = -1
	}

	for i := 0; i < n; i++ {
		if !alive[i] {
			continue
		}

		best := -1
		var bestEntry *Entry
		bestGap := 0.0

		if left := prev[i]; left >= 0 {
			gap := players[i].MMR - players[left].MMR
			if gap >= 0 && gap <= radii[i] && preferCandidate(gap, players[left], bestGap, bestEntry) {
				best = left
				bestEntry = players[left]
				bestGap = gap
			}
		}
		if right := next[i]; right >= 0 {
			gap := players[right].MMR - players[i].MMR
			if gap >= 0 && gap <= radii[i] && preferCandidate(gap, players[right], bestGap, bestEntry) {
				best = right
				bestEntry = players[right]
				bestGap = gap
			}
		}

		if best < 0 {
			continue
		}

		low, high := i, best
		if low > high {
			low, high = high, low
		}
		a := players[low]
		b := players[high]

		pairs = append(pairs, Pair{
			A:         a.ID,
			B:         b.ID,
			MMRA:      a.MMR,
			MMRB:      b.MMR,
			Gap:       math.Abs(a.MMR - b.MMR),
			RadiusA:   radiusOf(p.cfg, a),
			RadiusB:   radiusOf(p.cfg, b),
			WideningA: a.WideningCount,
			WideningB: b.WideningCount,
			SameTier:  sameTier(p.cfg.TierWidth, a.MMR, b.MMR),
		})

		delete(p.table, a.ID)
		delete(p.table, b.ID)
		remove(i)
		remove(best)
	}

	return pairs
}

// WideningLevel returns the number of widening steps a player with joinedAt
// has reached at now under cfg. The result is capped at cfg.MaxWidenings.
func WideningLevel(cfg Config, joinedAt, now time.Time) int {
	return wideningLevel(cfg.normalized(), joinedAt, now)
}

func wideningLevel(cfg Config, joinedAt, now time.Time) int {
	if now.Before(joinedAt) {
		return 0
	}
	if cfg.WidenInterval <= 0 {
		return cfg.MaxWidenings
	}
	level := int(now.Sub(joinedAt) / cfg.WidenInterval)
	if level < 0 {
		return 0
	}
	if level > cfg.MaxWidenings {
		return cfg.MaxWidenings
	}
	return level
}

func radiusOf(cfg Config, entry *Entry) float64 {
	base := cfg.BaseRadius
	if !entry.HasMMR {
		base = cfg.UnratedBaseRadius
	}
	return base + float64(entry.WideningCount)*cfg.WidenStep
}

func sameTier(tierWidth, a, b float64) bool {
	return int64(math.Floor(a/tierWidth)) == int64(math.Floor(b/tierWidth))
}

func compareEntriesByMMR(a, b *Entry) int {
	if a.MMR < b.MMR {
		return -1
	}
	if a.MMR > b.MMR {
		return 1
	}
	if a.JoinedAt.Before(b.JoinedAt) {
		return -1
	}
	if a.JoinedAt.After(b.JoinedAt) {
		return 1
	}
	return cmp.Compare(a.ID, b.ID)
}

// preferCandidate reports whether cand should replace the current best
// candidate. Closer MMR wins; equal distance prefers the longer-waiting
// player and then the lexicographically smaller ID for deterministic
// tie-breaking.
func preferCandidate(gap float64, cand *Entry, bestGap float64, best *Entry) bool {
	if best == nil {
		return true
	}
	if gap != bestGap {
		return gap < bestGap
	}
	if !cand.JoinedAt.Equal(best.JoinedAt) {
		return cand.JoinedAt.Before(best.JoinedAt)
	}
	return cand.ID < best.ID
}
