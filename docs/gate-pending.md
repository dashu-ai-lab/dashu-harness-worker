# GATE_PENDING 台账与候选开关清单

本清单是 `dashu-harness-worker-dev` 的开发线登记，与 `docs/conflict-register.md` 配套。所有条目状态固定为 `GATE_PENDING`、默认关闭；代码交付、静态校验、隔离测试与 `openspec validate --strict` 都不提级为联签、契约冻结、真实联验或生产放行。**移交 ≠ 解除 ≠ 启用**。

| 候选／门禁 | 登记内容 | 默认关闭行为 | 责任域 | 状态 |
|---|---|---|---|---|
| `P1_MCP_TOOL_SELECTION` | P1-MCP 与材料／工具选集，输入 Schema 根 Schema 与 `$defs/p0` 分档 | 目标档保持 `P0_BG_TARGET_V1`，工具与材料集合为空，不注册候选入口 | 契约联签方、Worker | `GATE_PENDING` |
| `EGRESS_PROTECTION_20S` | 20s 内未取得有效门禁更新则封闭出站 | 不启用候选时间档，续租／门禁失效按失败关闭处理 | 联合评审方、任务中心 | `GATE_PENDING` |
| `STOP_DELIVERY_40S` | 优雅停止 10s + 强制停止与证据确认 10s + 成果与结果提交 20s | 不启用交付预算，不以代码既有 10s 停止窗口提级为契约口径 | 联合评审方、验收 | `GATE_PENDING` |
| `REL_05` | 首批放行边界：无材料、无企业模板、无显式企业上下文、无工具的单模型小文本 | 只登记顺序，不作为已放行批次 | 发布责任域 | `GATE_PENDING` |
| `ERR_01` | 消费未知选码，需新登记 504 段编号 | 不改义 `504001`、不自行编号、不为匹配编号改接口状态 | 审批域接口负责人、错误码维护方 | `GATE_PENDING` |
| `IDEM_02` | 幂等键保留期 | 不推定冻结值，原键恢复与提交查证不写成可查证依据 | 任务中心、成果、计量、发布及合规 | `GATE_PENDING` |
| `REV_03` | 撤权封闭生效边界 | 只承诺边界可证明与逐次在线验权，不承诺跨域原子顺序 | Identity／权限、Engine、任务中心等 | `GATE_PENDING` |
| `SSE_04` | 模型网关六项协议覆盖 | 非流式 `model-gateway-adapter` 只作隔离试点，不进 `P0-BG` 放行 | 网关／Higress、Worker、计量、验收 | `GATE_PENDING` |
| `AUD_05` | 审计意图承载 | 不新建 `/audit/intents` 私有路径、不自拟接线 | 安全／审计域与各写入域 | `GATE_PENDING` |
| `BG_S_CASES` | `BG-S01`–`BG-S31`（含 `BG-S27`–`S31`）设计侧判据 | 静态核对不勾为通过、不写成联签或放行证据 | 测试与验收责任域 | `GATE_PENDING` |
| `DUAL_BACKEND_CHECK` | `DOCKER_GVISOR`／`KUBERNETES_GVISOR` 双后端可行性与停止后 SDK/业务连接完整关闭 | 不宣称已验证、已部署或已支持 Kata/Firecracker 备选 | 部署与验收责任域 | `GATE_PENDING` |
| `CONTRACT_FREEZE` | `BG-J01`–`BG-J05`／`D1`–`D18`、`P0-BG → P0-LOCAL → P1-MCP` 放行顺序 | 不登记候选路由、不冻结机器契约、不宣称生产放行 | 契约联签方、发布责任域 | `GATE_PENDING` |
| `EXPIRES_AT_MINUS_90S_BASELINE` | `expires_at − 90s` 作为不晚于权威提交时点的保守计时基准，独立待实测候选 | 不启用该基准，不从回执到达重计、不倒推提交时点、不补发追赶 | 联合评审方、任务中心、部署与验收责任域 | `GATE_PENDING` |
| `EFFECTIVE_UNTIL_MINUS_40S_BOUND` | 「实际有效截止减 40s」出口保护上界，与保守基准取较早者，独立待实测候选 | 不启用该上界、不推迟权威截止、不以代码既有 10s 停止窗口提级为契约口径 | 联合评审方、部署与验收责任域 | `GATE_PENDING` |

## 代码侧断言

`internal/worker/gates.go` 登记同一组候选 ID 与固定状态，`gates_test.go` 用表驱动 `t.Run` 断言：每个候选默认关闭、显式启用请求不改变状态、`CandidateRoutes()` 为空、状态恒为 `GATE_PENDING`。台账与代码清单必须同步修改，任何一侧单独开启都视为越权提级。
