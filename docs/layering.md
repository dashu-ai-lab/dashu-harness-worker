# internal/worker 分层分组与依赖方向

按 04 代码组织与分层规范 §2「内部 `domain`、`application`、`transport`、`infrastructure` 或等价结构」，本仓库采用同包内的职责分组（等价结构），不把 18 个存量文件做一次性搬迁；分组边界由 `internal/worker/architecture_test.go` 的架构红线断言强制。

| 职责组 | 承接文件 | 允许依赖 |
|---|---|---|
| 入口／领域模型 | `model.go`、`fault.go`、`gates.go` | 仅标准库与 `internal/platform/specconst` 静态登记码；不得引用 `net/http`、`os/exec`、组合根或适配层 |
| 可取消运行循环 | `runner.go` | 领域模型与窄端口接口；不直接更新账本、不替用户授权 |
| 接口适配 | `client.go`、`execution.go`、`identity.go`、`bridgeruntime.go`、`bridgeruntime_unix.go`、`bridgeruntime_other.go` | 领域模型、标准库、受管外部协议；不得导入数据库驱动或演示适配器 |
| 证据与回执 | `journal.go` | 领域模型与原子文件写；只保存恢复必要关联，不成为任务或账本权威 |

组合根位于 `cmd/harness-worker`（`main.go` 命令入口、`assembly.go` 装配、`root.go` 单一组合根、`ports.go` 仓内窄端口实现），依赖方向为组合根 → 适配/运行循环 → 领域模型，禁止反向依赖。测试夹具（`*_test.go` 中的 `fixture*`／`preflightRuntime`／`commandModel`）不得出现在生产源码；`TestArchitectureRedLineCounterexamples` 用注入反例证明断言会阻断而非恒真。

零业务库红线：生产源码不得导入 `database/sql`、`github.com/lib/pq`、`github.com/go-sql-driver/mysql` 或 `gomonkey`；长任务可对账、重试尊重幂等与租约、回执关联任务/请求/版本/归因。
