// Package matchmaking builds score-balanced team matches.
//
// A matcher groups players whose scores are close in sorted order, then splits
// each group into two teams of equal size. The split uses a fast serpentine
// draft and falls back to an exact search when the fast split exceeds the
// configured score-difference threshold. This keeps lobbies close without
// turning matchmaking into a quadratic search over the whole pool.
//
// [Pool] is safe for concurrent use. It owns a single lock and never calls
// user code while holding it, so enqueueing and matching cannot deadlock each
// other. A player ID can be queued at most once at a time, and every match
// removes its players from the pool exactly once.
package matchmaking

import (
	"context"
	"errors"
	"math/bits"
	"slices"
	"sync"
	"time"
)

const (
	// DefaultTeamSize is the number of players on each team.
	DefaultTeamSize = 5

	// DefaultMaxScoreDifference is the default maximum allowed difference
	// between the total scores of the two teams.
	DefaultMaxScoreDifference int64 = 50

	// maxTeamSize bounds exact search space per match. A team cannot be
	// larger than maxTeamSize without making the fallback search too
	// expensive for a real-time matcher.
	maxTeamSize = 8
)

var (
	// ErrInvalidConfig reports a team size or score threshold that cannot be
	// used by the matcher.
	ErrInvalidConfig = errors.New("matchmaking: invalid config")

	// ErrPlayerAlreadyQueued reports a player ID that is already waiting in
	// the pool.
	ErrPlayerAlreadyQueued = errors.New("matchmaking: player is already queued")
)

// PlayerID identifies a player in a pool.
type PlayerID uint64

// Player is one queued player.
type Player struct {
	ID    PlayerID
	Score int64

	// JoinedAt is when the player entered the pool. It is informational:
	// the matcher sorts by score first so that a late arrival cannot pull a
	// queue into a lopsided lobby.
	JoinedAt time.Time
}

// Config controls matchmaking.
type Config struct {
	// TeamSize is the number of players on each team. Zero means
	// DefaultTeamSize. It must be between 1 and 8.
	TeamSize int

	// MaxScoreDifference is the largest acceptable absolute difference
	// between the total scores of the two teams. A score difference equal to
	// this value is acceptable. Zero means an exact balance is required.
	MaxScoreDifference int64
}

// DefaultConfig returns the usual 5v5 configuration.
func DefaultConfig() Config {
	return Config{
		TeamSize:           DefaultTeamSize,
		MaxScoreDifference: DefaultMaxScoreDifference,
	}
}

func (c Config) normalized() (Config, error) {
	if c.TeamSize == 0 {
		c.TeamSize = DefaultTeamSize
	}
	if c.TeamSize < 1 || c.TeamSize > maxTeamSize {
		return Config{}, ErrInvalidConfig
	}
	if c.MaxScoreDifference < 0 {
		return Config{}, ErrInvalidConfig
	}
	return c, nil
}

func (c Config) matchSize() int {
	return c.TeamSize * 2
}

// Match is one completed lobby.
type Match struct {
	ID uint64

	TeamA []Player
	TeamB []Player

	TeamAScore int64
	TeamBScore int64

	// ScoreDifference is abs(TeamAScore - TeamBScore).
	ScoreDifference int64
}

// Lopsided reports whether the match's team scores differ by more than max.
func (m Match) Lopsided(max int64) bool {
	return m.ScoreDifference > max
}

// Stats describes the matches produced by a matcher.
type Stats struct {
	Matches              int
	MatchedPlayers       int
	WaitingPlayers       int
	LopsidedMatches      int
	MaxScoreDifference   int64
	TotalScoreDifference int64
}

// LopsidedRatio returns the fraction of matches whose score difference
// exceeded the configured threshold.
func (s Stats) LopsidedRatio() float64 {
	if s.Matches == 0 {
		return 0
	}
	return float64(s.LopsidedMatches) / float64(s.Matches)
}

// AverageScoreDifference returns the mean team score difference per match.
func (s Stats) AverageScoreDifference() float64 {
	if s.Matches == 0 {
		return 0
	}
	return float64(s.TotalScoreDifference) / float64(s.Matches)
}

// MatchPlayers splits players into balanced matches.
//
// The returned matches contain copies of the input players. At most one
// incomplete group, fewer than 2*TeamSize players, is returned as unmatched.
// MatchPlayers does not retain players and is safe to call concurrently.
func MatchPlayers(players []Player, config Config) (matches []Match, unmatched []Player, err error) {
	cfg, err := config.normalized()
	if err != nil {
		return nil, nil, err
	}

	ordered := slices.Clone(players)
	slices.SortFunc(ordered, func(a, b Player) int {
		if a.Score != b.Score {
			if a.Score < b.Score {
				return -1
			}
			return 1
		}
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})

	size := cfg.matchSize()
	matches = make([]Match, 0, len(ordered)/size)
	for len(ordered) >= size {
		window := ordered[:size]
		choice := chooseTeams(window, cfg.TeamSize, cfg.MaxScoreDifference)
		matches = append(matches, choice.makeMatch(window))
		ordered = ordered[size:]
	}
	return matches, ordered, nil
}

type teamChoice struct {
	mask uint16
	n    int
	diff int64
}

func (c teamChoice) makeMatch(window []Player) Match {
	teamASize := bits.OnesCount16(c.mask)
	teamA := make([]Player, 0, teamASize)
	teamB := make([]Player, 0, c.n-teamASize)
	var sumA, sumB int64
	for i := 0; i < c.n; i++ {
		player := window[i]
		if c.mask&(1<<i) != 0 {
			teamA = append(teamA, player)
			sumA += player.Score
		} else {
			teamB = append(teamB, player)
			sumB += player.Score
		}
	}

	// Keep the team ordering deterministic and independent of which
	// partition implementation won.
	if sumA > sumB || (sumA == sumB && teamA[0].ID > teamB[0].ID) {
		teamA, teamB = teamB, teamA
		sumA, sumB = sumB, sumA
	}

	diff := sumA - sumB
	if diff < 0 {
		diff = -diff
	}
	return Match{
		TeamA:           teamA,
		TeamB:           teamB,
		TeamAScore:      sumA,
		TeamBScore:      sumB,
		ScoreDifference: diff,
	}
}

// chooseTeams returns a serpentine split when it already satisfies maxDiff.
// That path is linear in the group size and is what normal queues take. Only
// groups that miss the threshold pay for an exact partition search.
func chooseTeams(window []Player, teamSize int, maxDiff int64) teamChoice {
	snake := serpentineChoice(window, teamSize)
	if snake.diff <= maxDiff {
		return snake
	}
	best := exactChoice(window, teamSize)
	if best.diff < snake.diff {
		return best
	}
	return snake
}

// serpentineChoice assigns the strongest player to A, then two to B, two to
// A, and so on. Equivalent adjacent scores end up on opposite teams without
// putting all high scores on one side.
func serpentineChoice(window []Player, teamSize int) teamChoice {
	n := teamSize * 2
	var mask uint16
	var sumA, sumB int64
	for pos := 0; pos < n; pos++ {
		index := n - 1 - pos
		block := (pos + 1) / 2
		if pos == 0 || block%2 == 0 {
			mask |= 1 << index
			sumA += window[index].Score
		} else {
			sumB += window[index].Score
		}
	}
	diff := sumA - sumB
	if diff < 0 {
		diff = -diff
	}
	return teamChoice{mask: mask, n: n, diff: diff}
}

type combination struct {
	mask uint16
	a    []uint8
}

var combinationCache sync.Map // map[combinationKey][]combination

type combinationKey struct {
	n int
	k int
}

func exactChoice(window []Player, teamSize int) teamChoice {
	n := teamSize * 2
	combos := combinationsFor(n, teamSize)

	var total int64
	for _, p := range window {
		total += p.Score
	}

	bestDiff := int64(1<<63 - 1)
	var bestMask uint16
	for _, combo := range combos {
		var sumA int64
		for _, index := range combo.a {
			sumA += window[index].Score
		}
		sumB := total - sumA
		diff := sumA - sumB
		if diff < 0 {
			diff = -diff
		}
		if diff < bestDiff {
			bestDiff = diff
			bestMask = combo.mask
			if bestDiff == 0 {
				break
			}
		}
	}
	return teamChoice{mask: bestMask, n: n, diff: bestDiff}
}

func combinationsFor(n, k int) []combination {
	key := combinationKey{n: n, k: k}
	if cached, ok := combinationCache.Load(key); ok {
		return cached.([]combination)
	}

	var result []combination
	indices := make([]uint8, 0, k)
	var mask uint16
	var visit func(start int)
	visit = func(start int) {
		if len(indices) == k {
			result = append(result, combination{
				mask: mask,
				a:    slices.Clone(indices),
			})
			return
		}
		remaining := k - len(indices)
		for i := start; i <= n-remaining; i++ {
			mask |= 1 << i
			indices = append(indices, uint8(i))
			visit(i + 1)
			indices = indices[:len(indices)-1]
			mask &^= 1 << i
		}
	}
	visit(0)

	actual, _ := combinationCache.LoadOrStore(key, result)
	return actual.([]combination)
}

// Pool is a concurrency-safe waiting room.
type Pool struct {
	mu      sync.Mutex
	config  Config
	waiting map[PlayerID]Player
	nextID  uint64
	stats   Stats
}

// NewPool creates an empty pool.
func NewPool(config Config) (*Pool, error) {
	cfg, err := config.normalized()
	if err != nil {
		return nil, err
	}
	return &Pool{
		config:  cfg,
		waiting: make(map[PlayerID]Player),
	}, nil
}

// Enqueue adds a player to the pool. It returns ErrPlayerAlreadyQueued if the
// same ID is already waiting.
func (p *Pool) Enqueue(player Player) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.waiting[player.ID]; ok {
		return ErrPlayerAlreadyQueued
	}
	if player.JoinedAt.IsZero() {
		player.JoinedAt = time.Now()
	}
	p.waiting[player.ID] = player
	return nil
}

// Remove cancels a waiting player. It reports whether the player was present.
func (p *Pool) Remove(id PlayerID) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.waiting[id]; !ok {
		return false
	}
	delete(p.waiting, id)
	return true
}

// Len returns the number of waiting players.
func (p *Pool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.waiting)
}

// MatchNow removes every complete group from the pool and returns the matches
// it formed. Players in an incomplete tail remain queued.
//
// The pool lock is held across the whole operation. That deliberately makes
// concurrent MatchNow calls disjoint: a player can never be copied into two
// result batches or assigned twice.
func (p *Pool) MatchNow() []Match {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.waiting) < p.config.matchSize() {
		return nil
	}

	players := make([]Player, 0, len(p.waiting))
	for _, player := range p.waiting {
		players = append(players, player)
	}

	matches, unmatched, err := MatchPlayers(players, p.config)
	if err != nil {
		// The config was validated by NewPool, so this cannot happen unless
		// Config gains an invalid field later.
		panic(err)
	}

	p.waiting = make(map[PlayerID]Player, len(unmatched))
	for _, player := range unmatched {
		p.waiting[player.ID] = player
	}

	for i := range matches {
		p.nextID++
		matches[i].ID = p.nextID
	}
	p.recordMatchesLocked(matches)
	return matches
}

func (p *Pool) recordMatchesLocked(matches []Match) {
	p.stats.Matches += len(matches)
	for _, match := range matches {
		p.stats.MatchedPlayers += len(match.TeamA) + len(match.TeamB)
		p.stats.TotalScoreDifference += match.ScoreDifference
		if match.ScoreDifference > p.stats.MaxScoreDifference {
			p.stats.MaxScoreDifference = match.ScoreDifference
		}
		if match.Lopsided(p.config.MaxScoreDifference) {
			p.stats.LopsidedMatches++
		}
	}
}

// Stats returns cumulative match statistics plus the current waiting count.
func (p *Pool) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	stats := p.stats
	stats.WaitingPlayers = len(p.waiting)
	return stats
}

// Run matches the pool periodically until ctx is done. onMatch is called
// outside the pool lock, so it may enqueue or inspect the pool safely.
func (p *Pool) Run(ctx context.Context, interval time.Duration, onMatch func(Match)) {
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	if onMatch == nil {
		onMatch = func(Match) {}
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, match := range p.MatchNow() {
				onMatch(match)
			}
		}
	}
}
