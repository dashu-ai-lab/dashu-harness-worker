// 本文件收敛报告层的受理语义、结果状态、按原因链选码与权威终态复位。
// 行为口径取自 HWRR-02/03/04/05/06、design.md D8 及 API 分册 §1.5／§4.12；
// 字段与编号只作适配，不自行编号、不借用 Workflow Engine 专属码、不启用候选。
package worker

// 报告层线规对照（复述 API 分册 §1.5、协调附件 §4.12 与 HWRR-02/03/04/06）：
// /results 只提交已知结果意图，不直接写任务终态；请求体不含证据字段。
// outcome 只允许 SUCCEEDED／FAILED／CANCELLED，FAILED 必填六位 failure_code。
// artifact_refs 必传且最多 100 项；成功意图必须有非空且已持久的确切 Ref 集。
// 停止、容量、网关、计量及成果接纳保护由任务中心独立查证，
// Worker 不传成果提交证明、不申请接纳保护、不代判权或重算费用。
// 200 + RECONCILING 仅是持久处理回执，不是终态确认，旧回执查证不恢复执行权。
// 未知、失租或无报告权不新写，不把未知映射为 FAILED 或 CANCELLED。
// 报告应答丢失按原键与原操作查原决定，不换键、不改请求体、不清空待报告状态。
// 同键同参重新验权后返回原回执，同键异参返回 409002。
// 报告头固定 Idempotency-Key（16–128）、X-Request-ID 与 Cache-Control: no-store。
// event.summary 取 1–4096 个 UTF-8 字符；finishReport 仅在权威终态回执核对后复位。
// 异常返回统一 code／message／data 三字段信封，失败 data 为 null，
// 并同时带已登记六位码、可安全展示描述与原因链。
// AUD-05／ERR-01／IDEM-02 只登记 GATE_PENDING，不自行选 504 段编号或推定保留期。
// 静态校验与隔离测试的证据等级单独标注，不宣称联签、真实联验或生产放行。

import (
	"errors"
	"slices"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// ErrAcceptedPending 表示 202 仅受理：继续按原键查证，不展示成功。
// 它不是新的编号，仍由登记码包承载码、可安全展示描述与原因链。
var ErrAcceptedPending = specconst.Fail(specconst.CodeInternalError,
	"受理中，继续按原键与原操作查证", nil)

// reportReason 只用于内部原因链诊断，不进入错误的可展示描述或响应正文。
type reportReason string

func (r reportReason) Error() string { return string(r) }

// ValidateReportEvent 核对 event.summary 的 1–4096 个 UTF-8 字符范围。
// null 摘要、空串、超长与非法 UTF-8 都不上报，不截断降级。
func ValidateReportEvent(e Event) error {
	// NULL 摘要、空串、超长与非法 UTF-8 都不上报，不截断降级。
	if !e.valid() {
		return withCause(ErrInvalid, reportReason("event.summary 不满足 1-4096 字符范围"))
	}
	return nil
}

// ReportRequest 固定 §1.5 的原键、请求关联与 no-store 三个报告头口径。
// Idempotency-Key 取 16–128 字符且丢回执不换键；X-Request-ID 每次更新。
type ReportRequest struct {
	IdempotencyKey string
	RequestID      string
	CacheControl   string
}

func ValidateReportRequest(h ReportRequest) error {
	// 原键长度与字符集取自 §4.12 的 16–128 口径，重试不换原键。
	if len(h.IdempotencyKey) < 16 || len(h.IdempotencyKey) > 128 ||
		!keyPattern.MatchString(h.IdempotencyKey) || !keyPattern.MatchString(h.RequestID) ||
		h.CacheControl != "no-store" {
		return withCause(ErrInvalid, reportReason("报告头不满足原键、请求关联或 no-store 口径"))
	}
	return nil
}

// ReportObservation 是本地运行结果的可信观察，不进入 /results 请求体。
// STOPPED 只是可信停止，UNKNOWN／OUTCOME_UNKNOWN 保留原意图交任务中心恢复。
type ReportObservation struct {
	State  string
	Reason string
}

func undecidedObservation(s string) bool {
	switch s {
	case "UNKNOWN", "OUTCOME_UNKNOWN", "STOPPED", "RECONCILING", "TIMEOUT",
		"PENDING", "VERIFYING", "ACCEPTED":
		return true
	default:
		return false
	}
}

// AcceptReport 只放行状态—原因一致且结果结构合法的确定本地终态。
// 超时未决不写成确定失败，可信停止不自动映射取消，RECONCILING 不是终态。
func AcceptReport(obs ReportObservation, r Result) error {
	// UNKNOWN／STOPPED／RECONCILING／超时都保留原意图，不提交领域结果。
	// 可信停止还需可信取消决定与有效租约，不能自动映射 CANCELLED。
	if undecidedObservation(obs.State) {
		// 报告层 STOPPED→CANCELLED 是明确反例，必须拒绝而非默认映射。
		if obs.State == "STOPPED" && r.Outcome == "CANCELLED" {
			return withCause(ErrInvalid, reportReason("可信停止不等于可信取消决定"))
		}
		return withCause(ErrHeld, reportReason("观察未决，保留原意图交任务中心恢复"))
	}
	// 结果结构由 FAILED 条件必填六位码与 artifact_refs ≤100 共同界定。
	if !r.valid() || terminal("RECONCILING") {
		return withCause(ErrInvalid, reportReason("结果结构或终态口径不合法"))
	}
	// 仅 COMPLETED／FAILED 两类确定观察可上报，且状态与原因必须匹配。
	switch obs.State {
	case "COMPLETED":
		if obs.Reason != "" || r.Outcome != "SUCCEEDED" {
			return withCause(ErrInvalid, reportReason("完成状态与结果不一致"))
		}
	case "FAILED":
		if (obs.Reason != "PREPARE_FAILED" && obs.Reason != "RUNTIME_FAILED") || r.Outcome != "FAILED" {
			return withCause(ErrInvalid, reportReason("失败状态与条件必填原因不一致"))
		}
	default:
		return withCause(ErrInvalid, reportReason("未知本地观察不得提交领域结果"))
	}
	return nil
}

// codedChainHas 沿原因链查找指定登记码，支持 errors.Join 的多分支原因。
// 选码只看已登记码，不从文案或 HTTP 状态猜测编号。
func codedChainHas(err error, want int) bool {
	for e := err; e != nil; {
		if c, ok := e.(*specconst.CodedError); ok && c.Code == want {
			return true
		}
		// errors.Join 的多分支原因也要逐支检查，不漏掉下游已登记码。
		if group, ok := e.(interface{ Unwrap() []error }); ok {
			for _, child := range group.Unwrap() {
				if codedChainHas(child, want) {
					return true
				}
			}
			return false
		}
		next, ok := e.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		e = next.Unwrap()
	}
	return false
}

// BridgeFailureCode 按原因链给桥接与层间失败选已登记六位码。
// 503002 用于确认授权依赖不可用，403001 为确定权限拒绝，其余按 500001。
func BridgeFailureCode(err error) int {
	if err == nil {
		// 其余原因（含超时未决）按明确内部异常收敛，不扩写 504001 语义。
		return CodeInternalFault
	}
	// 授权依赖不可用优先于确定权限拒绝，避免把 503002 误判为 403001。
	if errors.Is(err, ErrUnavailable) || codedChainHas(err, CodeAuthorityUnavailable) {
		return CodeAuthorityUnavailable
	}
	// 403001 只用于确定权限拒绝，资格不可判定不冒充确定拒绝。
	if codedChainHas(err, CodePermissionDenied) {
		return CodePermissionDenied
	}
	return CodeInternalFault
}

// BridgeFault 把桥接失败收敛为「登记码 + 可安全展示描述 + 原因链」的层间错误。
// 外层码按原因链重选，原码只留在原因链中供诊断，不扩写 504001 等语义。
func BridgeFault(err error) error {
	return specconst.Fail(BridgeFailureCode(err), "", err)
}

// FinishReportAfterReceipt 仅在权威终态回执与 run_key 一致且结果完全匹配后复位。
// 未决、RECONCILING、错绑或引用不一致都不复位本轮围栏，也不重复投递。
func FinishReportAfterReceipt(j *Journal, key string, receipt Task, job Pull, result Result) error {
	// 权威终态核对同时覆盖原键、结果结构、任务范围与确切 Ref 集。
	if j == nil || !keyPattern.MatchString(key) || !result.valid() ||
		!receipt.matches(job) || receipt.ID != job.Claim.Task ||
		recoveryStatus[receipt.Status] || !terminal(receipt.Status) ||
		receipt.Status != result.Outcome || !slices.Equal(receipt.Artifacts, result.Artifacts) {
		// RECONCILING 与错绑回执都不复位围栏，避免重复投递相同报告。
		return withCause(ErrHeld, reportReason("未取得与 run_key 一致的权威终态回执"))
	}
	return j.finishReport(key)
}

// GateRegistration 只登记待签状态、差异与责任域，不代表联签或放行证据。
type GateRegistration struct {
	ID         CandidateID
	Status     string
	Difference string
	Owner      string
}

// GateRegistrations 把 AUD-05／ERR-01／IDEM-02 仅登记为 GATE_PENDING。
// 不自行选 504 段编号、不推定幂等键保留期、不写审计或代责任域签认。
func GateRegistrations() []GateRegistration {
	// 三条登记只写状态与差异，不代责任域签认或推定键保留期。
	return []GateRegistration{
		{ID: CandidateAUD05, Status: GatePendingStatus,
			Difference: "审计意图承载待签认，Worker 不写审计", Owner: "联合评审方"},
		{ID: CandidateERR01, Status: GatePendingStatus,
			Difference: "消费未知选码待签认，不自行选 504 段编号", Owner: "联合评审方"},
		{ID: CandidateIDEM02, Status: GatePendingStatus,
			Difference: "幂等键保留期待签认，不推定取值", Owner: "联合评审方"},
	}
}
