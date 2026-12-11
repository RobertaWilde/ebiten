# bansync：多服封禁一致性同步

`bansync` 是新增在 Ebitengine 仓库内的独立服务端模块，只使用 Go 标准库，不触达图形 API。它解决“玩家在 A 服被封，换到 B 服立即登录”的漏洞：封禁写入本地后，在阈值内广播到全部可达节点；断链期间保留事件日志，恢复后按版本向量补齐。

## 五条硬约束

| 要求 | 实现 | 可执行证据 |
| --- | --- | --- |
| 封禁在阈值内全网生效 | `PropagationLimit = 100ms`；`Cluster.BanFrom` 写入本地后沿当前拓扑的最小生成树广播，返回前逐个节点确认事件已应用 | `TestBanPropagatesNetworkWideWithinLimit` 断言 5 节点全部拒绝该玩家且耗时不超过 100ms；`TestSimulationMeetsAllServiceThresholds` 对 120 次封禁断言 P99 与 max 均不超过 100ms |
| 同步开销不超过基线的 1.1 倍 | 健康路径只发送接收方缺失的事件前缀；断链修复交换版本向量并只传缺失后缀 | `TestSyncTrafficStaysWithin110PercentOfBaseline` 先同步 3000 条事件，再追加 1 条，断言两次的 `ActualBytes/BaselineBytes <= 1.10`；基准按同一编码器计算全量状态重放成本 |
| 网络中断后可补同步 | 每节点保留每个 origin 的连续事件流；`Sync` 交换 `VersionVector`，按缺口发送；`Cluster.Start` 每 `20ms` 自动反熵 | `TestPartitionHealsAndCatchesUp` 把 5 节点切成 2/3 两区，各自写入后恢复，断言三个封禁在全节点生效；`TestBackgroundSyncRepairsAfterHeal` 证明无需新写入也能自动补齐 |
| 并发写入无冲突 | 事件按 `(Lamport, Origin, Seq)` 全序，状态取每个玩家的最大事件；合并是幂等、可交换、可结合操作；同 origin 流有 gap 时先缓冲 | `TestConcurrentConflictingWritesConverge` 让 128 个玩家同时收到来自不同节点的 ban/unban，恢复后所有节点获胜事件与准入结论一致；`go test -race` 通过 |
| 误封率低于阈值 | 自动封禁要求至少 3 个不同信号种类且组合置信度 `>= 0.995`；同种信号重复上报只取最高值，不能伪造佐证；弱证据只允许放行或转人工 | `TestFalsePositiveRateBelowThreshold` 使用 20 万正常样本和 5000 个恶意样本，断言误报率、误发现率均低于 `0.1%` 且检出率不低于 99%；`TestRiskRequiresIndependentCorroboration` 覆盖重复信号与单信号边界 |

## 数据模型

一次处罚是不可变事件：

```go
type Event struct {
    ID        EventID
    Player    PlayerID
    Action    Action // ban / unban
    Reason    string
    Evidence  []Signal
    Lamport   uint64
    CreatedAt time.Time
    ExpiresAt time.Time
}
```

每个节点维护：

- `events`：已连续应用的日志；
- `version[origin]`：每个节点已应用到的事件序号；
- `pending[origin][seq]`：乱序到达、等待前驱的缓冲；
- `state[player]`：该玩家的获胜事件。

并发 ban 与 unban 使用同一确定全序，不依赖墙钟。因此不同节点同时写入时不需要分布式锁，最终状态在事件集合相同时必然一致。锚定顺序为：

```text
(Lamport, Origin, Seq)
```

`Lamport` 在本地写入和观察远端事件时均推进；相同 Lamport 的并发事件由节点 ID 和序号确定性打破平局。

## 同步协议

### 健康路径

`BanFrom` 先在落点节点提交事件，再沿当前未断开的链路做 BFS：

1. BFS 树保证每个节点只收到一次新事件；
2. 父节点发送 `EventsSince(child.Version())`，所以即使子节点漏了前一条流也能一次补齐；
3. 事件完成本地应用后 `BanResult.Reached` 才包含该节点；
4. 对可达但仍在 gap 缓冲中的节点，回退到版本向量反熵。

### 断链恢复

`Cluster.Sync` 对每个连通节点对交换版本向量：

```text
target -> source: VersionVector
source -> target: events[origin][targetVersion+1:]
```

`Sync` 重复有限轮，直到一轮没有事件移动。链路恢复后无论是显式调用还是后台 tick，都会补齐断链期间所有 origin 的事件。

### 开销基线

测试中的 baseline 是旧方案每轮发送完整事件日志的成本；actual 是版本向量加缺失事件的实际编码长度。两者共用同一二进制编码器，避免把 JSON 与二进制差异误算成优化。健康广播的 actual 与最小必要广播完全同尺寸，不额外携带 ACK 或全文摘要。

## 风险策略与误封控制

`RiskPolicy` 默认值：

```go
MinConfidence:          0.995
MinIndependentSignals:  3
ReviewConfidence:       0.80
MaxFalsePositiveRate:   0.001
```

不同 `SignalKind` 视为独立证据；同种信号重复上报会去重。组合置信度按独立信号生存率计算：

```text
confidence = 1 - Π(1 - signalConfidence)
```

只有同时满足“至少 3 个独立信号”和“组合置信度达到 0.995”才自动封禁。其他情况返回放行或人工复核。`EvaluateRisk` 同时输出：

- `FalsePositiveRate = FP / benign`；
- `FalseDiscoveryRate = FP / (TP + FP)`；
- `DetectionRate = TP / malicious`。

## 快速使用

```go
cfg := bansync.DefaultClusterConfig()
cluster := bansync.NewCluster(cfg)
for _, id := range []bansync.NodeID{"cn-1", "cn-2", "cn-3"} {
    _, _ = cluster.AddNode(id)
}

result, err := cluster.Ban(ctx, "player-42", "signed cheat signature", []bansync.Signal{
    {Kind: bansync.SignalCheatSignature, Confidence: 0.99},
})
if err != nil {
    // 本地封禁已提交，但未在传播预算内到达全部可达节点。
}

// 登录、跨服转移、进入房间前统一调用：
if admission := cluster.MustNode("cn-2").Authorize("player-42"); !admission.Allowed {
    return admission.Reason
}

// 自动风险策略：
assessment, result, err := cluster.SubmitEvidence(
    ctx, "cn-1", "player-42",
    []bansync.Signal{
        {Kind: bansync.SignalCheatSignature, Confidence: 0.97},
        {Kind: bansync.SignalReplayMismatch, Confidence: 0.97},
        {Kind: bansync.SignalImpossibleInput, Confidence: 0.97},
    },
)
_ = assessment
_ = result
_ = err
```

集群中任意节点的 `Authorize` 都是封禁判定的唯一入口，网关不应缓存“本服未见过该玩家”的结论。

## 验证

```bash
go test ./bansync/... -count=1 -v
go test -race ./bansync/... -count=1
go vet ./bansync/...
go test -bench=BenchmarkBanPropagation5Nodes -benchtime=1000x -run='^$' ./bansync
go run ./bansync/cmd/bancheck --nodes=5 --bans=200 --seed=82178
```

`bancheck` 成功输出 `BAN_SYNC_CHECK_OK`，失败非零退出并输出 `BAN_SYNC_CHECK_FAILED`。

本模块不依赖 Ebitengine 图形 API，也不会调用 `internal/testing.MainWithRunLoop`，因此按仓库 `AGENTS.md` 的 Linux 测试规则不需要 `xvfb-run`。

## 生产落地映射

- 用 etcd/PostgreSQL 等持久化每个 origin 的连续事件流与已应用游标；节点重启后从上次游标恢复。
- 将 `Cluster` 的进程内广播替换为 gRPC/QUIC 双向流；保留“只发缺失前缀”和版本向量反熵。
- 网关在登录和跨服转移时都查询本地副本，不能用角色所在服缓存替代封禁判定。
- 将证据签名、模型版本和阈值写入 `Event.Evidence`，便于申诉审计与阈值回放。
- 100ms、1.1x、0.1% 是本模型的验收门槛；上线前应按真实 RTT、事件体积和业务误封成本重新标定。
