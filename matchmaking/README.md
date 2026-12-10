# Matchmaking fairness core

`matchmaking` is a standard-library-only Go package for rank-segment matchmaking.
It addresses the reported failure where rank-descending selection makes
high-segment players match first while low-segment players wait much longer.

## Guarantees

- **Cross-segment wait equity:** `PolicyFairEquity` orders segments by
  wait-equity pressure and interleaves one anchor from each segment round;
  inside a segment it uses FIFO age. Waiting also increases urgency and
  expands the compatibility window.
- **Hard resource bounds:** `Budget` caps queue size, candidates scanned per
  tick, compatibility comparisons per tick, and matches created per tick.
  `Result.Usage` reports every consumed counter and `BudgetExhausted` reports a
  cap stop.
- **Rule-level traceability:** every `Match` contains ordered `RuleStep`
  records with stable rule IDs, decisions, reasons, scores, and numeric
  evidence. `Match.DecisiveRule` identifies the rule that selected the anchor.
  `DiagnoseBias` / `DiagnoseRun` produce a `BiasReport` with segment wait
  statistics, ratios, and a primary `RuleCause`.

The legacy `PolicyRankPriority` is retained for regression comparison and
diagnosis. In the deterministic 4-segment, 240-player, 4-matches-per-tick
scenario, it produces a mean-wait ratio of about `7.88` and the diagnosis
locates the root cause as `rank_priority_order` (tier/wait correlation about
`-0.97`). The fair policy produces ratio `1.00` under the same caps.

## Quick start

```go
cfg := matchmaking.DefaultConfig()
cfg.Policy = matchmaking.PolicyFairEquity
cfg.Budget.MaxQueueSize = 10_000
cfg.Budget.MaxComparisonsPerTick = 200_000
cfg.Budget.MaxMatchesPerTick = 1_000

matcher, err := matchmaking.New(cfg)
if err != nil {
    log.Fatal(err)
}

err = matcher.Add(matchmaking.Player{
    ID:       "player-1",
    Tier:     0, // larger means a higher rank segment
    Rating:   1000,
    JoinedAt: time.Now(),
})

result, err := matcher.Match()
for _, match := range result.Matches {
    fmt.Println(match.ID, match.DecisiveRule, match.Explain())
}

report := matchmaking.DiagnoseBias(
    matchmaking.RecordsFromMatches(result.Matches),
    cfg.Equity,
)
fmt.Println(report.Conclusion)
```

For a time-stepped arrival simulation and full-run diagnosis, use
`matchmaking.RunSimulation`. The runnable comparison demo is:

```bash
GOTOOLCHAIN=local /home/dev/toolchains/go127/bin/go run ./examples/matchmaking
```

## Rule IDs

| Rule ID | Meaning |
| --- | --- |
| `queue_admission` | Validates players and enforces queue capacity. |
| `segment_equity` | Interleaves rank segments by wait-equity pressure. |
| `wait_aging` | Uses waiting time as urgency and window expansion. |
| `fifo_order` | Orders players inside a segment by enqueue time. |
| `rank_priority_order` | Legacy high-tier/rating-first anchor rule. |
| `rank_compatibility` | Filters by tier gap and rating distance. |
| `match_assembly` | Assembles the required number of compatible players. |
| `resource_budget` | Enforces candidate, comparison, match, and queue caps. |

## Testing

```bash
GOTOOLCHAIN=local /home/dev/toolchains/go127/bin/go test ./matchmaking -count=1 -v
GOTOOLCHAIN=local /home/dev/toolchains/go127/bin/go test -race ./matchmaking -count=1
```

The package has no Ebitengine or graphics dependency, so the Linux
`xvfb-run` requirement for graphics-backed Ebitengine tests does not apply.
