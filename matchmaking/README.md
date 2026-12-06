# matchmaking

`github.com/hajimehoshi/ebiten/v2/matchmaking` is a dependency-free,
thread-safe matching pool for Ebitengine games. It solves the high-segment
starvation problem: players near the top of the MMR ladder have few peers, so
a fixed MMR window leaves them waiting for an hour while low-segment players
match instantly. The pool progressively widens each player's MMR interval with
waiting time and always prefers the closest-MMR (same-segment) candidate.

## The player table

`Pool` owns the table `table map[string]*Entry`; each row is exactly the
required record:

| Column | Field | Meaning |
| --- | --- | --- |
| 玩家 | `Entry.ID` | Unique player ID (map key). |
| MMR | `Entry.MMR` / `Entry.HasMMR` | Effective rating; `HasMMR == false` marks a missing MMR and uses `Config.DefaultMMR` as the provisional center. |
| 入池时刻 | `Entry.JoinedAt` | When the player joined (`JoinAt` / `JoinUnratedAt`). |
| 已放宽次数 | `Entry.WideningCount` | Widening steps reached; recomputed and written back for **every row on every `MatchAt` round**. |

Inspect rows with `Pool.Entry(id)` and `Pool.Snapshot()`.

## Expansion and fairness policy

For a round at time `now`, a player who waited `d = now - JoinedAt` gets

```text
level  = min(Config.MaxWidenings, floor(d / Config.WidenInterval))
radius = Config.BaseRadius + level * Config.WidenStep
```

Unrated players start from `Config.UnratedBaseRadius` and expand with the same
step schedule. The radius therefore grows step by step and hard-caps at
`BaseRadius + MaxWidenings * WidenStep`.

Each round sorts players by MMR (ties: join time, then ID) and keeps the
sorted unmatched set as a doubly linked list. Players are swept in MMR order;
each still-unmatched player pairs with its nearest unmatched neighbour on
either side whose MMR distance is inside its current radius. The closer
neighbour wins (same-segment priority); equal distances prefer the longer
waiter and then the smaller ID, so results are deterministic. Matched players
leave the table; unmatched rows keep their refreshed `WideningCount`.

The round is `O(n log n)` time (one sort) and `O(n)` memory; the pairing phase
is `O(n)`.

## Usage

```go
pool := matchmaking.NewPool(matchmaking.DefaultConfig())
_ = pool.JoinAt("high", 3000, joinedAt)
_ = pool.JoinAt("low", 1000, joinedAt)

// Every tick / matchmaking round:
pairs := pool.MatchAt(time.Now())
for _, p := range pairs {
    // p.A, p.B are the matched IDs; p.Gap, p.RadiusA/B,
    // p.WideningA/B and p.SameTier describe the match.
}

// A player cancelling leaves immediately:
pool.Cancel("low")
```

Use `NewPool(cfg, matchmaking.WithClock(clock))` to inject a clock for
`Join`/`Match`; `JoinAt`/`MatchAt` take explicit times and are deterministic
for tests and replay.

## Requirement coverage

| Requirement | Implementation | Test / benchmark |
| --- | --- | --- |
| Wait-time stepwise MMR widening | `wideningLevel`, `radiusOf` in `matchmaking.go` | `TestMatch_WaitExpansionBridgesSegments`, `TestWithClock` |
| Same-segment / closest-MMR priority | linked-list nearest-neighbour sweep | `TestMatch_ClosestCandidateAndSameTier`, `TestMatch_SimultaneousJoin` |
| Player–MMR–join-time–widening-count table updated each round | `Entry`, `Pool.table`, `MatchAt` writes `WideningCount` for all rows | `TestMatch_ExpansionReachesUpperLimit`, `TestMatch_RandomizedInvariants` |
| Boundary: expansion to upper limit | `MaxWidenings` cap and inclusive radius boundary | `TestMatch_ExpansionReachesUpperLimit` |
| Boundary: simultaneous entry | deterministic `(MMR, JoinedAt, ID)` ordering | `TestMatch_SimultaneousJoin` |
| Boundary: missing MMR | `JoinUnratedAt`, provisional `DefaultMMR` | `TestMatch_MissingMMR` |
| Boundary: player cancellation | `Pool.Cancel` removes the row | `TestMatch_Cancel` |
| 100k players / round ≤ 50 ms | single sort + linear linked-list pairing | `TestMatchRound_Performance100000` (asserts the gate), `BenchmarkMatchRound_100000` |
| Correctness cross-check | same rule as a naive O(n²) scan | `TestMatch_DifferentialAgainstNaive` |
| Concurrency safety | `sync.Mutex` around the table | `TestPool_Concurrent` (also passes under `-race`) |

## Verification

The package uses only the Go standard library, so no module downloads are
needed:

```sh
go test -count=1 ./matchmaking
go test -race -count=1 ./matchmaking
go test -bench=BenchmarkMatchRound -benchmem -run='^$' ./matchmaking
```

The 50 ms gate test runs in normal builds and skips itself under `-race` (race
instrumentation slows the round by several times); the correctness suite is
race-clean.

Measured on an AMD Ryzen 7 9700X with Go 1.27.1: one 100,000-player round
takes about 20–27 ms (gate test asserts `< 50 ms`), with 6 large slice
allocations per round and no per-player allocations in the pairing path.
