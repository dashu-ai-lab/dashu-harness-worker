package worker

// 本文件登记未冻结候选与门禁的代码侧清单，与 docs/gate-pending.md 一一对应。
// 清单只描述登记状态，不代表责任域签认、契约冻结、真实联验或生产放行。
// 代码交付、静态校验与隔离测试都不得把任一候选提级为已启用。
// 技术方案文档定目标行为，清单定状态；代码只作适配，不反推规范。

// GatePendingStatus 是门禁台账的固定状态值。
const GatePendingStatus = "GATE_PENDING"

// CandidateID 是未冻结候选的稳定标识，用于台账与断言对齐。
type CandidateID string

// 候选标识集中声明，避免在多处以字符串字面量散落。
// 每个标识都能在 docs/gate-pending.md 找到同名条目与责任域。
const (
	// 执行档与工具候选：P1-MCP、出口保护、停止交付与首批放行边界。
	CandidateP1MCP            CandidateID = "P1_MCP_TOOL_SELECTION"
	CandidateEgressProtection CandidateID = "EGRESS_PROTECTION_20S"
	CandidateStopDelivery     CandidateID = "STOP_DELIVERY_40S"
	CandidateREL05            CandidateID = "REL_05"
	// 协议与门禁候选：选码、幂等保留期、撤权边界、SSE 协议与审计承载。
	CandidateERR01  CandidateID = "ERR_01"
	CandidateIDEM02 CandidateID = "IDEM_02"
	CandidateREV03  CandidateID = "REV_03"
	CandidateSSE04  CandidateID = "SSE_04"
	CandidateAUD05  CandidateID = "AUD_05"
	// 证据与放行候选：BG-S 判据、双后端待核、契约冻结与放行顺序。
	CandidateBGCases        CandidateID = "BG_S_CASES"
	CandidateDualBackend    CandidateID = "DUAL_BACKEND_CHECK"
	CandidateContractFreeze CandidateID = "CONTRACT_FREEZE"
	// 两个独立待实测时间候选：保守计时基准与保护上界，默认关闭且不启用 20s/40s 档。
	CandidateExpiresBaseline90s     CandidateID = "EXPIRES_AT_MINUS_90S_BASELINE"
	CandidateEffectiveUpperBound40s CandidateID = "EFFECTIVE_UNTIL_MINUS_40S_BOUND"
)

// Candidate 是一条候选登记：状态固定且默认关闭。
// 结构体不含可写开关，避免调用方在运行时改变候选状态。
type Candidate struct {
	ID      CandidateID
	Status  string
	Enabled bool
}

// candidates 是唯一代码侧登记源，新增候选须同步 docs/gate-pending.md。
// 所有条目的 Enabled 取零值 false，即候选一律默认关闭。
var candidates = [...]Candidate{
	{ID: CandidateP1MCP, Status: GatePendingStatus},
	{ID: CandidateEgressProtection, Status: GatePendingStatus},
	{ID: CandidateStopDelivery, Status: GatePendingStatus},
	{ID: CandidateREL05, Status: GatePendingStatus},
	{ID: CandidateERR01, Status: GatePendingStatus},
	{ID: CandidateIDEM02, Status: GatePendingStatus},
	{ID: CandidateREV03, Status: GatePendingStatus},
	{ID: CandidateSSE04, Status: GatePendingStatus},
	{ID: CandidateAUD05, Status: GatePendingStatus},
	{ID: CandidateBGCases, Status: GatePendingStatus},
	{ID: CandidateDualBackend, Status: GatePendingStatus},
	{ID: CandidateContractFreeze, Status: GatePendingStatus},
	{ID: CandidateExpiresBaseline90s, Status: GatePendingStatus},
	{ID: CandidateEffectiveUpperBound40s, Status: GatePendingStatus},
}

// Candidates 返回登记副本，调用方不能修改默认关闭状态。
// 副本用于测试与台账核对，不作为启用候选的依据。
func Candidates() []Candidate {
	// 逐条复制而非返回数组引用，避免外部写入登记表。
	out := make([]Candidate, len(candidates))
	copy(out, candidates[:])
	return out
}

// CandidateEnabled 返回登记表中的默认关闭状态；显式启用请求不改变该状态。
// 第二个参数保留给配置读取方，避免把配置写成契约已冻结的事实。
func CandidateEnabled(id CandidateID, _ bool) bool {
	// 按标识线性查表，登记规模固定且很小，无需额外索引。
	for _, c := range candidates {
		if c.ID == id {
			return c.Enabled
		}
	}
	// 未登记的候选一律视作关闭，不因未知标识放通。
	return false
}

// CandidateRoutes 返回已注册的候选入口；候选默认关闭时恒为空。
// 该函数供架构红线测试断言「无候选路由注册」使用。
func CandidateRoutes() []string {
	// 仅启用项才登记为入口，未冻结候选不会进入结果。
	routes := make([]string, 0)
	for _, c := range candidates {
		if c.Enabled {
			routes = append(routes, string(c.ID))
		}
	}
	return routes
}
