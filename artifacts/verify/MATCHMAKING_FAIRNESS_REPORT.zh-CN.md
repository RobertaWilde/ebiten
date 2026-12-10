# 分段撮合公平性与规则溯源报告（UID 80354）

## 需求对照

| 需求 | 交付实现 | 验证 |
| --- | --- | --- |
| 不同分段等待时间偏差在可接受范围 | `PolicyFairEquity` 按分段等待压力排序并轮转锚点；段内 FIFO；等待老化提升优先级并扩窗 | `TestFairEquityBalancesSegmentWait`；240 人四分段对照演示中平均等待比和 P95 比均为 `1.0000`，门禁 `1.25/1.50` |
| 撮合资源占用有上限 | `Budget` 限制队列人数、每 tick 候选扫描数、兼容性比较数、成组数；`Usage` 与 `BudgetExhausted` 输出实际占用和截断原因 | `TestQueueCapacityAndDuplicateRejection`、`TestComparisonBudgetIsHardCapped`、`TestMatchesPerTickBudgetIsHardCapped`、`TestConcurrentAddAndMatchInvariant` |
| 撮合结论能定位导致偏差的规则 | 每个 `Match` 保存有序 `RuleStep`、稳定规则 ID、证据和 `DecisiveRule`；`DiagnoseBias`/`DiagnoseRun` 输出分段等待统计、比值和 `PrimaryCause` | `TestRankPriorityBiasIsAttributedToRankRule` 断言旧策略主因是 `rank_priority_order`，分段/等待相关系数小于 `-0.9` |

## 实现位置

- `matchmaking/types.go:9`：策略、规则 ID、玩家、预算、配置、匹配结论和规则 trace 数据模型。
- `matchmaking/config.go:22`：默认公平配置、兼容窗口、公平阈值和资源上限；`Config.Normalize` 校验非法边界。
- `matchmaking/matchmaker.go:52`：并发安全的 `Add`/`Remove`/`Queue`/`Stats`。
- `matchmaking/matchmaker.go:134`：确定性 `MatchAt` tick、预算计数、成组和结论生成。
- `matchmaking/matchmaker.go:343`：三种锚点顺序；公平策略使用分段轮转，旧策略保留高分/高评分降序用于回归对照。
- `matchmaking/matchmaker.go:456`：伙伴选择先查同分段，再按段位距离查邻段，避免跨段消耗抵消公平锚点。
- `matchmaking/diagnostics.go:112`：分段等待分布、比值、相关性和规则归因。
- `matchmaking/diagnostics.go:281`：结合 tick 预算截断、剩余队列和到队分布的运行级诊断。
- `matchmaking/simulation.go:35`：确定性时间步进场景模拟器。
- `examples/matchmaking/main.go:39`：240 人、4 分段、每 tick 4 场的新旧策略对照演示。

## 确定性对照结果

场景：4 个分段，每段 60 人，共 240 人同时入队；`MatchSize=2`；每 tick 最多 4 场；`Step=1s`；运行 30 tick；队列上限 512；比较上限 200000/tick。

旧策略 `rank_priority`：

```text
segment tier=0 mean_wait=25.733333333s p95_wait=29s
segment tier=1 mean_wait=18.266666666s p95_wait=22s
segment tier=2 mean_wait=10.733333333s p95_wait=14s
segment tier=3 mean_wait= 3.266666666s p95_wait= 7s
equity pass=false mean_ratio=7.8776 p95_ratio=4.1429 limits=[1.25,1.50]
primary_rule=rank_priority_order rule_name=高分优先排序 correlation=-0.968
```

结论定位：`rank_priority_order` 按 `Tier desc, Rating desc` 选择锚点，高分段先消耗每 tick 的成组配额；诊断报告将其标为 `root_cause`。

新策略 `fair_equity`：

```text
segment tier=0 mean_wait=14.5s p95_wait=28s max_wait=29s
segment tier=1 mean_wait=14.5s p95_wait=28s max_wait=29s
segment tier=2 mean_wait=14.5s p95_wait=28s max_wait=29s
segment tier=3 mean_wait=14.5s p95_wait=28s max_wait=29s
equity pass=true mean_ratio=1.0000 p95_ratio=1.0000 limits=[1.25,1.50]
primary_rule=-
DEMO_CHECK=pass
```

P95 等于 28s 是因为 60 名玩家按每场 2 人、每段每 tick 一场分布；第 95 百分位落在第 28 个 tick 的场次，所有分段分布完全相同。

## 资源边界与复杂度

- 队列内存：`MaxQueueSize` 限制 map 中玩家数；超限 `Add` 返回 `ErrQueueFull` 并增加拒绝计数。
- 单 tick CPU：候选快照最多处理 `MaxCandidatesPerTick`；兼容性比较每次递增 `Usage.Comparisons`，达到 `MaxComparisonsPerTick` 立即停止；成组数达到 `MaxMatchesPerTick` 立即停止。
- 复杂度：队列规模 `Q <= MaxQueueSize`，比较次数 `C <= MaxComparisonsPerTick`；排序和分段构造为 `O(Q log Q + Q)`，匹配搜索为 `O(C)` 量级，trace 数量随实际成组和尝试有界。
- 并发：`Matchmaker` 使用互斥锁保护队列和计数器；`go test -race` 通过。

## 规则溯源示例

公平策略首场匹配的 trace 包含：

```text
[queue_admission/admission] accepted
[segment_equity/ordering] selected: segment pressure orders tiers ...
[wait_aging/ordering] applied: waiting duration increases urgency ...
[fifo_order/ordering] applied: inside a segment the oldest ...
[rank_compatibility/filter] applied: tier gap <= 0 and rating distance <= 200
[match_assembly/selection] selected
[resource_budget/capacity] applied
```

若运行旧策略，`Match.DecisiveRule` 为 `rank_priority_order`，并在证据中记录 `anchor_tier`、`anchor_rating`、`anchor_wait_seconds` 和 tick 内位置；`BiasReport.PrimaryCause` 给出规则 ID、中文名、贡献度、相关性和人工可读结论。

## 复现命令

在仓库根目录执行：

```bash
./artifacts/verify/verify-matchmaking.sh
```

该脚本自动选择本机 `/home/dev/toolchains/go127/bin/go`，设置 `GOTOOLCHAIN=local`，执行 `gofmt` 检查、`go vet`、9 个测试/示例、`-race`、构建和演示。完整输出保存于：

```text
artifacts/verify/matchmaking-verification.log
```

也可单独运行：

```bash
GOTOOLCHAIN=local GOCACHE=/home/dev/.cache/go-build \
  /home/dev/toolchains/go127/bin/go test ./matchmaking -count=1 -v

GOTOOLCHAIN=local GOCACHE=/home/dev/.cache/go-build \
  /home/dev/toolchains/go127/bin/go run ./examples/matchmaking
```

本包只依赖 Go 标准库，不使用 Ebitengine 图形 API 或 `internal/testing.MainWithRunLoop`，因此按仓库 `AGENTS.md` 的测试规则不需要 `xvfb-run`。
