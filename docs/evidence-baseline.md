# 开发线基线证据（2026-12-30）

变更 ID：`dashu-harness-worker-dev`。本文件只记录开发线命令输出与阻塞项，不作联签、契约冻结、真实联验或生产放行证据；「移交 ≠ 解除 ≠ 启用」。

## 环境口径

- 本机：`go version go1.27.5 darwin/arm64`、`node v25.9.0`、`GOTOOLCHAIN=local`。
- `go.mod` 要求 `go 1.24.0`；总体方案 V3.5 §11.3 冻结 Go `1.24.0`、Node.js `24.22.3`、SDK/Runtime `0.3.0-rc.4`。
- 本机工具链不等于冻结基线，以下结果不得冒充 `go1.24.0` 同条件复测。

## 四项基线命令（开工快照）

| 命令 | 结果 | 输出摘要 |
|---|---|---|
| `GOTOOLCHAIN=local go test ./... -count=1` | 通过 | `ok harness-worker/cmd/harness-worker 0.306s`；`ok harness-worker/internal/worker 13.037s` |
| `GOTOOLCHAIN=local go vet ./...` | 通过 | 无输出，退出码 0 |
| `node --test bridge.test.mjs sdk-probe.test.mjs` | 通过（含跳过） | `tests 21`、`pass 15`、`fail 0`、`skipped 6`、`duration_ms 104.087041` |
| `openspec validate dashu-harness-worker-dev --strict` | 通过 | `Change 'dashu-harness-worker-dev' is valid` |

## 六项质量门禁交付线复验（8.1）

| 命令 | 结果 | 输出摘要 |
|---|---|---|
| `gofmt -l internal/worker/*.go cmd/harness-worker/*.go` | 通过 | 无输出，退出码 0 |
| `GOTOOLCHAIN=local go test ./... -count=1` | 通过 | `ok dashu-harness-worker/cmd/harness-worker 0.235s`；`ok .../internal/platform/specconst 0.318s`；`ok .../internal/worker 15.443s` |
| `GOTOOLCHAIN=local go vet ./...` | 通过 | 无输出，退出码 0 |
| `GOTOOLCHAIN=local go test -race ./... -count=1` | 通过 | `ok .../cmd/harness-worker 1.858s`；`ok .../specconst 2.036s`；`ok .../internal/worker 19.011s` |
| `node --test bridge.test.mjs sdk-probe.test.mjs` | 通过（含跳过） | `tests 33`、`pass 27`、`fail 0`、`skipped 6`、`duration_ms 169.153959` |
| `openspec validate dashu-harness-worker-dev --strict` | 通过 | `Change 'dashu-harness-worker-dev' is valid` |

附加静态门禁：`python3 scripts/check_style.py` → `检查 30 个 Go 文件，违规 0 项`（gofmt、行宽 ≤120、函数 ≤80 行、简体中文有效注释 ≥30%、禁用运行时打桩）。
`openspec status --change "dashu-harness-worker-dev"` → `Progress: 4/4 artifacts complete`、`All planning artifacts complete!`。

具名常量与表驱动断言达标的核验证据：`internal/worker/model.go` 的冻结时间档常量与 `TestFrozenTimingGradesBoundSingleRequest`；
`internal/worker/gates.go` 的候选标识与 `gates_test.go` 逐项 `t.Run`；
第 5–7 组新增 9 个生产文件与 53 个表驱动测试函数，覆盖主路径／失败边界／拒绝后状态与副作用。
`-race` 覆盖 journal 并发写、目录 sync 与并发停止路径。

## 可重复联调入口（8.2）

`python3 scripts/integration-entry.py --workspace .tmp-integration` 是统一入口：自动建立 0700 私有隔离工作区、
按依赖顺序核对 9 项前置、输出带「模拟／真实组件集成／隔离端到端／正式验收」四级标注的 `report.json`。
`scripts/integration-entry.test.py` 提供 11 个隔离 Case（含整链响应支撑、密钥来源定位与构造阶段失败关闭断言），
只验证入口控制逻辑，等级固定为「模拟」，不作真实联验证据；流程构造阶段失败关闭或缺已配置密钥来源时，场景一律标 `NOT_RUN` 而非 `PREREQUISITES_READY`。
入口在 9 项前置齐备且能从已配置来源自动定位密钥后，按 04 §3.1 与控制面公开 V1.0.10 逐接口目录执行真实流程：
环境与身份读回、正式管理接口注册数据并回读标识/状态、版本 ETag 与封存、授权与调额前置流程、发布/任务受理（202 仅受理）
并轮询权威 `SUCCEEDED` 回执、六类边界（同键同参原 Location 复核、同键异参 `409002`、越权 `403001`、撤权后原键重放 `403001`、
原预览摘要过期 `409001`、条件不匹配 `412001`）均以正式响应与独立读回支撑拒绝副作用断言、可重入收尾与生命周期回收
（收尾前另读当前 `ETag`，不以过期修订发出条件修改）。
34 个 `(method, path)` 均可在控制面正式目录中核查，无自行构造的候选或私有路由；写操作必带 16–128 位稳定 `Idempotency-Key`，
只读预览不发送幂等键，条件修改必带强 `If-Match`；`202` 的 `Location` 必须指向正式操作查询路径，成功回执须含
`receipts`、`consumption_ref` 且 `verified_generation` 与预览期望代次、当前绑定代次一致；`code`/`message`/`data` 信封、
`floor(code/1000)==HTTP`、`no-store` 与 `X-Request-ID` 不符一律失败关闭。
密钥来源按 §3.1 自动定位为已配置环境变量名、0600 私有文件或 `DEEPSEEK_API_KEY`，只判存在性不取明文；
`HARNESS_INTEGRATION_REGISTRATION_INPUT` 提供已声明测试范围的权威引用，不自行推导摘要与版本。
本次复跑结果：`evidence_grade=模拟 scenarios=NOT_RUN blockers=9`，退出码 2；六类边界场景（正常／无权／撤权／过期／重复／失败）
与注册回读、真实回执等待、原条件复测等步骤全部 `NOT_RUN`，逐项列出缺失的环境变量名。
报告只登记变量名、标识与状态，不写密钥明文、原始响应或渲染后指令；未取得真实回执时不构造成功结论，
不以 Mock 端到端结果声称验收通过，也不自行提级到「正式验收」。

## BG-S 设计侧判据核对（8.3）

`docs/bg-s-case-review.md` 输出 `BG-S01`–`BG-S31` 逐项状态／差异／责任域，
对照 `接口评审状态清单.md` 第 20–21 行与第 290–296 行送审签认单。
31 项统一为「设计侧静态核对／未测试／未联签」，`BG_S_CASES` 及其余候选仍为 `GATE_PENDING`、默认关闭，无条目被提级或勾选。

## 阻塞项（单列，不视为通过）

- `GOTOOLCHAIN=go1.24.0` 同条件复测未取得：本机仅有 `go1.27.5`，以 `GOTOOLCHAIN=local` 结果记录，不手写替代校验结论。
- Node 集成用例 6 项 `skipped`：1 项 `locked SDK deployment entry accepts only verified profile and ports`（# SKIP），5 项依赖 `HARNESS_PROBE_SDK_ROOT` 指向已安装 SDK 包目录。
- Go 关键集成路径依赖 `HARNESS_PROBE_NODE`、`WORKER_TEST_GOVERNANCE_RUNNER`／`WORKER_TEST_GOVERNANCE_READ` 等外部夹具环境变量，默认测试不覆盖；仓内无 CI 配置。
- 联调入口 9 项前置全部缺失（任务中心／受治理网关／成果／计量正式源站、注册凭据、密钥来源、授信额度、已核验后端、回执等待预算），
  故 8.2 的真实组件集成、隔离端到端与正式验收证据未取得；报告按四级标注为「模拟」并单列阻塞。
- 真实流程还需 `HARNESS_INTEGRATION_REGISTRATION_INPUT` 指定的已声明测试范围注册输入，以及可用的 HTTPS 正式源站与授信凭据；
  缺任一则按原步骤精确登记阻塞，不以固定成功响应或 Mock 代替。受治理模型调用路径与四类证据（实际模型响应、调用关联 ID、
  可信计量、结算回执）仍受 `SSE_04_GOVERNED_MODEL_PATH`／`SSE-04` 门禁约束：端点未在权威文档冻结，入口不自行构造 Higress 端点，
  报告单列该阻塞，`GATE_PENDING` 不提级。
- `dashu-document` 基线时已有 2 个与本变更无关的未提交改动（总体方案 V3.5 域名规划 53 行、04 规范 1 行），已登记于 `docs/conflict-register.md` 历史证据冲突；
  复核时该仓另有 70 个文件的 2026-12-30 文档批量调整（+410/−478，含总体方案 V3.5 `:778` 本期范围调整、目录名归位、图 2A 私有路径标注、
  状态清单与验收清单仅坐标归位）。该批属本变更之外的正式文档改动，本变更不触碰、不归因、不作为证据，也不据此宣称「正式文档无改写」；
  已核对其未改 Worker 技术方案／API 分册的方法、路径、字段、状态、错误码，状态清单 Worker 条目与 `GATE_PENDING` 状态未变。
- 隔离工作区临时目录清理受本机沙箱限制未执行，已在 `.gitignore` 登记 `.tmp-integration*/`，不进入交付内容。
- `HWEC-04` 的 `RESULT` 8 个必填字段与 `harness-worker-output-v1.schema.json` RESULT 分支 7 个必填字段不一致，
  已按 `HWHA-06` 登记于 `docs/conflict-register.md` 协议冲突（登记内容／默认阻断／责任域／所需证据）；
  未作口径裁决，不改写正式 Schema、增量规格或正式文档正文，也不以代码或 Schema 现状反推规格。
- 本批目录名归位后，`docs/conflict-register.md` 方案命名与目录冲突及 OpenSpec 制品仍以现在时描述「文档链接目录漂移」；
  已按 `HWHA-06` 只登记状态变化、默认阻断、责任域与所需证据，不自行销项、不代台账下结论、不改增量规格正文，销项须责任域确认。
- 总体方案 `:778` 字面「状态清单／时序图／验收清单本期均不改动」与本批仅目录坐标归位存在表述差异（契约层未变，与「协议暂时不改」一致），
  已登记于 `docs/conflict-register.md` 版本状态冲突，交文档维护方／接口清单维护方确认，开发线不代判。
- `接口评审状态清单.md:46` 仍登记本地相对链接悬空 31 条（跨仓机器稿路径）、67 条请求响应配对待人工确认，
  以及 G1–G6 与 5 组 `GATE_PENDING` 未销项；目录归位不解除这些，也不解除 8.2 的真实联调前置。
- 按技术方案与约束复核上述两项（2026-12-30，仅开发线登记，不代裁决）：`07 - OpenSpec 规范驱动开发约束 V1.0.md:8` 按「是否改变正式需求／验收口径／接口语义」区分变更，
  本批 Worker 两份文档 12／10 行、状态清单 27／26 行、验收清单 4／4 行均为链接与层级坐标替换，属纯文字勘误／排版，
  且是 `接口评审状态清单.md:285` 每次文档变更后静态校验项的履行；不以契约改动开头，不落入 `:283` 变更顺序，
  与总体方案 V3.5 `:778`「协议暂时不改」的契约层含义及 `:272` 单一状态源一致。故「字面被违反」不成立；字面表述若需修正，
  由文档维护方改为「契约层不改动，文档目录坐标与登记同步」，销项仍按 `HWHA-06`／D1／`接口评审状态清单.md:46`「移交 ≠ 解除 ≠ 启用」
  与总体方案 V3.5 `:722` 待文档维护方／接口清单维护方签认单。本轮只登记上述核对结论，不改正式文档、机器 Schema、增量规格正文或
  `dashu-harness-worker` 代码，不销项、不解除 `GATE_PENDING`、不勾 8.2，该核对轮次未归档；取得签认后按 `:283` 与
  `07 - OpenSpec 规范驱动开发约束 V1.0.md:15` 先更新 OpenSpec 制品。
- 归档登记（2026-12-30，用户裁决「暂无无法联调，先归档」并选择不同步规格）：按 `openspec-archive-change` 流程把
  `openspec/changes/dashu-harness-worker-dev` 移入 `openspec/changes/archive/2026-12-30-dashu-harness-worker-dev`；
  制品 4/4 完成、任务 `41 total / 40 completed`（1 项未完成，即 8.2）。按 `--skip-specs` 口径，6 个增量规格随变更进入 archive，
  不合并进 `openspec/specs/`，主规格正文无改写。该归档**不掩盖未交付内容**：8.2 仍为 `- [ ]`，9 项 `HARNESS_INTEGRATION_*` 前置全缺，
  联调报告 `evidence_grade=模拟`、6 类边界 `NOT_RUN`、6 步中仅「自动隔离环境与依赖顺序初始化」`DONE`；
  `docs/gate-pending.md` 14 行 `GATE_PENDING` 与候选开关全部默认关闭，`BG_S_CASES`、`SSE-04`／`ERR-01`、G1–G6 均未销项。
  归档不关闭门禁，不等于责任域签认、契约冻结、路由注册、真实联验或生产放行，也不解除文档维护方／接口清单维护方的签认单
  与字面口径确认事项；任务 #12 保持 `in_progress`、#18 保持 `pending`。恢复 8.2 仍须补齐 9 项前置、
  `HARNESS_INTEGRATION_REGISTRATION_INPUT`、已声明测试范围授权与受治理模型路径门禁，取得真实回执及四级证据后才勾 8.2。

## 证据等级

上述命令与交付物均为开发线静态/隔离单元测试等级，按 04 §3.1 四级标注属于「模拟／真实组件集成／隔离端到端／正式验收」中的模拟与隔离组件级证据，不写为正式验收等级；`docs/gate-pending.md` 的 `BG_S_CASES` 与其余条目仍为 `GATE_PENDING`。
