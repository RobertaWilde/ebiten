# roomscale：游戏房间扩缩容一致性迁移参考实现

本目录是一个独立的 Go module（`module roomscale`，`go 1.21`，只使用标准库），位于 Ebitengine 仓库内但不依赖任何引擎 API。基线仓库是客户端引擎，没有房间/匹配服务，因此按题目要求新增这套可执行的服务端一致性模型与验收测试，避免改动引擎本身。

题目现象：服务器扩缩容期间，“正在匹配”的玩家与“已进房”的玩家被路由到不同实例，同一房间的两名玩家互相看不到对方。根因是匹配提交、房间创建、实例 placement、缩容排空没有放进同一个一致性协议：房间可能被两个实例同时持有，路由表在状态迁移完成前切换，旧实例又不拒绝旧 epoch 的写请求。

## 五条硬约束与自动化证据

所有断言都在提交内的 Go 测试中，可用 `go test` 直接复核，性能门槛是真实断言而不是日志口号。

| 题目要求 | 实现位置 | 测试与断言 |
| --- | --- | --- |
| 扩容与缩容期间房间状态一致 | `Cluster.AddInstance`、`Cluster.ChooseTarget`、`Registry.CAS`、迁移提交点；每个轮次后 `Cluster.Verify` 与 `CheckVisibility` | `TestScaleOutKeepsPlacementsStable`（扩容两次后老房间 owner 与 epoch 不变、24 个房间双方可见）；`TestTenScaleRoundsNoAccumulation` 每轮后 Verify 全部 placement/宿主/房间一致；`TestRegressionLegacyShardingSplitsMatchedPlayers` 先复现旧分片的分裂，再证明新原子绑定不分裂 |
| 缩容时进行中的对局不受影响 | 房间显式生命周期 `PhasePlaying` 与 `Room.BeginGame/EndGame`；`DrainOptions.ProtectActiveGames` 的排空等待循环：Playing 房间不迁移，留在源实例继续收 tick，对局结束后才进入迁移波 | `TestScaleInKeepsActiveGameOnSource`（通道同步：排空调用观测到 `waiting_for_active_game` 后，断言房间仍在源实例、阶段仍为 playing、迁移历史为空；期间 5 条 tick 全部生效；`EndGame` 后才发生唯一一次迁移，且记录 `PhaseAtStart != playing`，终态计数 8/8）；`TestTenRoundsProtectedScaling`（10 轮每轮 3 局，共 30 局全部被排空等待，90 次迁移无一发生在 playing 阶段） |
| 单次迁移 P99 不超过 200 ms | `Config.MigrationTimeout` 默认 200ms 预算；`MigrationRecord.Duration` 覆盖冻结快照、JSON 编码、FNV 校验、目标预备、激活、Registry CAS、源端墓碑全过程；`Percentile` 最近秩 P99 | `TestMigrationP99Within200ms`（200 个带 40 条命令状态的房间逐个真实迁移，断言 `P99 <= 200ms`，本机实测 P99 约 0.26ms、max 约 1.65ms）；两个十轮场景同样强制 P99 门槛；CLI `--p99-limit` 可改阈值 |
| 并发迁移无状态丢失 | 每房间互斥锁加 Registry 栅栏加单调 `Epoch` 的 CAS 击剑；快照含 checksum、成员、分数与已应用命令集合；迁移并发信号量；命令带稳定幂等 ID，迁移窗口内 `Cluster.Submit` 按当前路由重试 | `TestConcurrentMigrationsPreserveAllState`（64 个房间、16 并发迁移，逐房间断言 Counter/已应用命令数/2 名成员/双方可见/全局 Verify）；`TestConcurrentDuplicateCommandAppliesOnce`（128 goroutine 同一命令只计一次）；十轮场景中同一批房间被反复迁移后逐房间对账；`go test -race` 全部通过 |
| 连续十轮扩缩容不累积异常 | `RunSimulation`（10 轮：每轮扩容一个实例并放新房间，再排空并删除轮换的最老实例，命令流量与排空并发，同一批房间跨轮反复迁移）与 `RunProtectedSimulation`（游戏保护版十轮） | `TestTenScaleRoundsNoAccumulation`（52 房间、5160 条命令、200 次迁移，逐房间 Counter 与幂等日志精确等于发送数，每轮 Verify、指标 `ActiveMigrations=0/FailedMigrations=0`、最终 P99 断言）；`TestTenRoundsProtectedScaling`（命令 8340/8340 或测试配置 5640/5640 守恒、30 局保护、P99 断言） |

额外的失败语义（题目未强制但属于同一协议的正确性底座）由 `resilience_test.go` 覆盖：目标预备失败、目标激活失败都会补偿回滚，源房间阶段与计数不变、路由仍指源、目标暂存副本被丢弃、失败指标正确；超过 25ms 预算的慢传输触发 `context.DeadlineExceeded` 并回滚。

## 一致性协议要点

- 每个房间在 `Registry` 中只有一条 placement；迁移用单调递增 `Epoch` 做 CAS，提交后旧 owner 的房间副本成为带 forward 目标的 fenced tombstone，旧 epoch 写请求会被阶段/身份检查拒绝。
- `CreateMatchedRoom` 在同一把创建锁内创建房间聚合、写入全部匹配玩家并写入 placement；两名玩家拿到的路由端点必然是同一个房间，从机制上消除“匹配/进房分到不同实例”。
- 扩容只新增实例并推进拓扑；老房间 placement 不动，新匹配与新房间只落到非 draining 的健康实例（最少房间数加 ID 平局确定性选择）。
- 缩容先 `SetDraining(true)` 停止接收新房间，再按房间分批并发 handoff。普通房间执行：冻结并生成 checksum 快照、目标端预备暂存、目标端激活、Registry CAS 切路由（线性化点）、源端标记墓碑；CAS 之前的任何失败都回滚源栅栏并丢弃目标副本。
- 对局保护模式下，`PhasePlaying` 房间不进入迁移波，排空循环轮询直到 `EndGame`（对局结束）后再迁移；实例在所有房间处理完后才从集群删除。
- 快照复制 `applied` 命令集合，配合命令幂等 ID，迁移窗口内的客户端重试不会重复计分或丢命令。

## 运行验收

该目录是嵌套 module，需要先进入目录再运行（仓库根的 `go ./...` 按 Go module 规则不会进入嵌套 module）。要求 Go 1.21 及以上，无第三方依赖、无需网络。

```bash
cd /home/dev/feedback/uid82149/roomscale

# 全部 14 个测试（本机默认 go 为 /home/dev/.local/bin/go，指向 go1.21.13）
go test ./... -count=1 -v

# 并发与数据竞争检测（需要 gcc）
go test -race ./... -count=1

# 十轮扩缩容 CLI（默认负载：52 房间 / 5160 命令 / 200 迁移）
go run ./cmd/scalecheck --rounds=10

# 游戏保护版十轮（每轮 3 个进行中对局，验证缩容不打断对局）
go run ./cmd/scalecheck --protected --rounds=10

# 迁移性能基准
go test -bench=BenchmarkMigrateRoom -benchtime=200x -run=^$ ./...
```

若默认 `go` 过旧或触发工具链下载，可显式使用本机已安装的 Go 1.27.1：

```bash
GOTOOLCHAIN=local GOPROXY=off /home/dev/tools/go1.27.1/bin/go test ./... -count=1
```

两个 CLI 成功时分别打印 `SCALE_CHECK_OK` 与 `SCALE_CHECK_OK_PROTECTED`，任一不变量或 P99 门槛失败会以非零退出码打印 `SCALE_CHECK_FAILED`。

## 本机实测（2026-12，16 核共享机器、其他任务并行编译时）

- Go 1.21.13 与 Go 1.27.1 下 `go test ./...` 全部通过；`go test -race ./...` 全部通过，无 DATA RACE；`gofmt` 与 `go vet` 干净。
- `TestMigrationP99Within200ms`：n=200，p50 约 26µs，p99 约 0.26ms，max 约 1.65ms。
- 默认十轮 CLI：10 轮、52 房间、5160 命令、200 次迁移，p50 约 0.55ms，p99 约 2.4ms，max 约 2.7ms，限制 200ms。
- 保护版十轮 CLI：10 轮、30/30 个对局被等待保护、108 房间、8340 命令全部守恒、90 次迁移，p99 约 2.1ms。

这些数字来自进程内可执行模型：迁移包含真实的 JSON 快照编码与 FNV 校验和并发协议开销，但没有真实网络 RTT 与持久化 I/O。它们用于验证协议正确性与 200ms 预算在模型负载下有数量级余量；生产落地时需要按真实快照大小、序列化格式和跨机 RTT 重新校准 P99，并为大状态采用增量日志/分片快照。

## 目录结构

- `types.go`：领域类型、阶段枚举、`MigrationRecord`、`MigrationP99Limit = 200ms`。
- `registry.go`：权威 placement 表与带 epoch 比较的 CAS。
- `room.go` / `host.go`：房间聚合（幂等命令、快照/恢复、击剑阶段）与实例宿主。
- `cluster.go`：集群编排、`MigrateRoom` 分阶段协议与补偿、并发排空、游戏保护等待循环、`Verify`/`CheckVisibility` 审计、命令路由重试。
- `simulation.go`：默认十轮扩缩容验收场景。
- `protected_simulation.go`：游戏保护版十轮验收场景。
- `metrics.go` / `latency.go` / `clock.go` / `errors.go`：计数器、P99 最近秩、时钟接缝与错误哨兵。
- `faults.go`：测试用故障注入接缝（预备/激活失败、延迟）。
- `*_test.go`：14 个测试，覆盖需求映射表中的全部断言与回滚/回归/性能。
- `bench_test.go`：迁移基准。
- `cmd/scalecheck/main.go`：可执行验收 CLI（两种十轮模式、可调负载与 P99 阈值）。

## 接入真实服务的映射

- `Registry` 换成 etcd/Consul/带版本号的数据库行，CAS 必须是真实原子操作；placement 变更即路由切换。
- 当前进程内 Host 快照传输换成 gRPC/QUIC 直传或对象存储 checkpoint，保留 checksum 校验与预备/激活/丢弃三阶段语义。
- 客户端网关按 `RoomID` 查询 placement；收到迁移重定向后携带 `Epoch` 重连，旧实例拒绝旧 epoch 写请求。
- 缩容控制器对进行中对局默认等待自然结束（本实现的保护模式），或对长对局实现带增量日志的热迁移；迁移预算超时则保留实例、告警并重试，不能直接终止对局。
- 观测侧记录每次迁移的冻结、编码、传输、提交耗时与 P99，按生产快照规模持续校验 200ms SLA。
