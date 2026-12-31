package worker

// 本文件承接 HWRC-02：部署证据评审稿 Evidence 的 13 个必填字段、
// state（RUNNING/STOPPED/NEVER_CREATED/UNKNOWN）与 capacity_state
// （PENDING/RELEASED/UNKNOWN）组合及 4 条 if/then 约束。
// 停止或未创建证明不得替代独立容量证明；权威读取不可用返回 503002 正式依赖错误，
// 不伪造 NEVER_CREATED 或无实例事实，证据读取本身也不授执行许可。
// 权威 GET 由任务中心独立查证身份读取，本适配不新增 Worker 业务路由或入站。

//
// 线规对照（HWRC-02）：
// 评审稿 GET /worker-execution-evidence 只由任务中心独立查证身份读取，
// 按完整坐标读取部署权威的原实例或创建封闭事实，不写、不停止、不做实时扫描。
// 权威期限按 Worker API §4.2 计算，不由到达时间或重投延长。
// RUNNING、STOPPED 均须有可信原 backend、实例 UID 和证据；
// STOPPED 还须证明原实例进程树退出且出口已封闭。
// NEVER_CREATED 必须带原登记 backend、UID 为 null，且证明不可逆封闭与从未提交创建。
// UNKNOWN 表示原作用域可定位但证据不足，UID 与 backend 可为 null，不释放容量、不再派。
// 任何停止或未创建证明均不代替独立容量证明，容量 RELEASED 须另带回收事实引用。
// 证据源不完整而作用域可确认时返回 UNKNOWN；权威读取不可用返回 503，不伪造无实例事实。
// 停止、容量与恢复条件各自独立核验，静态校验与隔离测试不提级为验收证据。
//
import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 两组枚举逐字取自评审稿，停止证明与容量证明是彼此独立的事实。
// UNKNOWN 表示原作用域可定位但证据不足，不释放容量、不再派。
// 证据状态与容量状态枚举，逐字取自评审稿 Evidence.state / capacity_state。
const (
	EvidenceRunning      = "RUNNING"
	EvidenceStopped      = "STOPPED"
	EvidenceNeverCreated = "NEVER_CREATED"
	EvidenceUnknown      = "UNKNOWN"

	CapacityPending  = "PENDING"
	CapacityReleased = "RELEASED"
	CapacityUnknown  = "UNKNOWN"
)

// 13 个必填项固定登记，缺项、额外属性与 null 冒充实参都失败关闭。
// 字段名不得自造，也不用本地状态补全 UID、后端或证据引用。
// required 的 13 个字段固定登记，顺序与评审稿一致；additionalProperties 为 false。
var (
	evidenceRequired = [...]string{
		"tenant_id", "environment_ref", "task_id", "attempt_id", "claim_id", "epoch",
		"backend", "instance_uid", "state", "observed_at", "evidence_ref",
		"capacity_state", "capacity_evidence_ref",
	}
	evidenceStates = [...]string{EvidenceRunning, EvidenceStopped, EvidenceNeverCreated, EvidenceUnknown}
	capacityStates = [...]string{CapacityPending, CapacityReleased, CapacityUnknown}
)

// 结构反例按 400001 返回；权威读取不可用按 503002 返回。
// 描述可安全展示，上游原文、凭据与诊断细节只留在原因链。
// 证据侧拒绝哨兵同样带登记码、可安全展示描述与原因链。
var (
	errEvidenceShape    = specconst.Fail(specconst.CodeInvalidStructure, "部署证据结构不合法", nil)
	errEvidenceFields   = specconst.Fail(specconst.CodeInvalidParameter, "证据必填或 if/then 组合不合法", nil)
	errEvidenceMismatch = specconst.Fail(specconst.CodeAuthorizationDown, "部署证据与原坐标不匹配", nil)
)

// 结构体 json 标签即评审稿 Evidence 的 13 个必填字段名。
// backend、instance_uid、evidence_ref、capacity_evidence_ref 允许 null，
// 因此使用指针保留「null」与「缺失」的区别，再由严格解码核对必填。
// observed_at 由 RFC3339 时刻承载，不从本地时钟补写观察时点。
// Evidence 是 GET /internal/v1/worker-execution-evidence 的 data 线规。
// backend/instance_uid/evidence_ref/capacity_evidence_ref 允许 null，用指针保留区别。
type Evidence struct {
	TenantID            string    `json:"tenant_id"`
	EnvironmentRef      string    `json:"environment_ref"`
	TaskID              string    `json:"task_id"`
	AttemptID           string    `json:"attempt_id"`
	ClaimID             string    `json:"claim_id"`
	Epoch               int64     `json:"epoch"`
	Backend             *string   `json:"backend"`
	InstanceUID         *string   `json:"instance_uid"`
	State               string    `json:"state"`
	ObservedAt          time.Time `json:"observed_at"`
	EvidenceRef         *string   `json:"evidence_ref"`
	CapacityState       string    `json:"capacity_state"`
	CapacityEvidenceRef *string   `json:"capacity_evidence_ref"`
}

// 原 run_key 四字段与 Epoch 上界按评审稿 Epoch 与技术方案 §3 核对。
// 不透明标识只要求非空，不把句柄正则套到 ID 上。
// runKeyValid 复核 run_key 四字段与 epoch 上界，不新增协议字段。
func runKeyValid(k inputRunKey) bool {
	return schemaID(k.Task) && schemaID(k.Attempt) && schemaID(k.Claim) &&
		k.Epoch >= 1 && k.Epoch <= maxEpoch
}

// NullableId 允许 null 或非空字符串；空串不能冒充已证实例或证明引用。
// nullableID 对应 NullableId：null 或非空的字符串，空串不得冒充已证事实。
func nullableID(v *string) bool { return v == nil || schemaID(*v) }

// Evidence.backend 允许 null；非 null 时只取两个已核验 gVisor 后端。
// Kata/Firecracker 与双后端复验结论仍为待核状态，不生成部署证据。
// nullableBackend 对应 Evidence.backend 的三种取值；控制侧 backend 不允许 null。
func nullableBackend(v *string) bool {
	return v == nil || slices.Contains(controlBackendEnums[:], *v)
}

// 汇总枚举、必填取值、NullableId 与四条 if/then 组合约束。
// 组合非法一律失败关闭，不降级为 UNKNOWN 或 NEVER_CREATED。
// valid 汇总 13 必填取值、两个枚举、NullableId 与 4 条 if/then 组合。
func (e Evidence) valid() bool {
	if !slices.Contains(evidenceStates[:], e.State) ||
		!slices.Contains(capacityStates[:], e.CapacityState) {
		return false
	}
	for _, v := range []string{e.TenantID, e.EnvironmentRef, e.TaskID, e.AttemptID, e.ClaimID} {
		if !schemaID(v) {
			return false
		}
	}
	if e.Epoch < 1 || e.Epoch > maxEpoch || e.ObservedAt.IsZero() {
		return false
	}
	if !nullableID(e.InstanceUID) || !nullableID(e.EvidenceRef) ||
		!nullableID(e.CapacityEvidenceRef) || !nullableBackend(e.Backend) {
		return false
	}
	return evidenceStateThen(e) && capacityThen(e)
}

// RUNNING/STOPPED 须带可信原 backend、原 UID 与不可变证据引用。
// STOPPED 还须由独立事实证明进程树退出与出口封闭，代码不推定。
// NEVER_CREATED 的 UID 必须为 null，且证明原坐标不可逆封闭、从未提交创建。
// UNKNOWN 的 evidence_ref 必须为 null，禁止据此伪造无实例事实。
// evidenceStateThen 落实 state 的三条 if/then：
// RUNNING/STOPPED 须有可信原后端、UID 与证据；NEVER_CREATED 的 UID 为 null；
// UNKNOWN 的 evidence_ref 必须为 null，且不得据此推定无实例。
func evidenceStateThen(e Evidence) bool {
	switch e.State {
	case EvidenceRunning, EvidenceStopped:
		return e.Backend != nil && e.InstanceUID != nil && e.EvidenceRef != nil
	case EvidenceNeverCreated:
		return e.Backend != nil && e.InstanceUID == nil && e.EvidenceRef != nil
	case EvidenceUnknown:
		return e.EvidenceRef == nil
	}
	return false
}

// RELEASED 只在 state 为 STOPPED/NEVER_CREATED 且有独立容量证明引用时成立。
// PENDING/UNKNOWN 不得携带容量证明引用；停止证明不替代独立容量证明。
// 容量未证时保留占位，不在原围栏另建实例。
// capacityThen 落实容量 if/then：RELEASED 须状态为 STOPPED/NEVER_CREATED 且
// 有独立 capacity_evidence_ref；其余容量状态不得携带容量证明引用。
func capacityThen(e Evidence) bool {
	if e.CapacityState == CapacityReleased {
		return (e.State == EvidenceStopped || e.State == EvidenceNeverCreated) &&
			e.CapacityEvidenceRef != nil
	}
	return e.CapacityEvidenceRef == nil
}

// 先核对 13 个必填字段与字段集合，再严格解码拒绝重复键和未知字段。
// if/then 组合不成立返回 400001 结构错误并保留原因链。
// DecodeEvidence 严格解码并核验 13 必填、禁止未知字段与全部 if/then 组合。
func DecodeEvidence(raw []byte) (Evidence, error) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || len(fields) != len(evidenceRequired) {
		return Evidence{}, withCause(errEvidenceShape, errEvidenceFields)
	}
	for _, name := range evidenceRequired {
		if _, ok := fields[name]; !ok {
			return Evidence{}, withCause(errEvidenceShape, errEvidenceFields)
		}
	}
	var e Evidence
	if err := strict(raw, &e); err != nil {
		return Evidence{}, withCause(errEvidenceShape, err)
	}
	if !e.valid() {
		return Evidence{}, withCause(errEvidenceShape, errEvidenceFields)
	}
	return e, nil
}

// 回显原租户、环境与原 run_key 四元组；错绑即证据不匹配。
// 不允许以最新登记、请求形状或历史证据替换原坐标。
// matches 核对证据回显的原租户、环境与原 run_key 四元组，错绑一律拒绝。
func (e Evidence) matches(s Scope, key inputRunKey) bool {
	return e.TenantID == s.Tenant && e.EnvironmentRef == s.Environment &&
		e.TaskID == key.Task && e.AttemptID == key.Attempt &&
		e.ClaimID == key.Claim && e.Epoch == key.Epoch
}

// 只读窄端口供隔离校验组合约束，不发起扫描、停止、回收或关闭创建。
// 权威 GET 由任务中心独立查证身份读取，Worker 不注册业务入站路由。
// EvidenceSource 是部署权威事实的只读窄端口，供隔离校验注入可信来源。
// 按权威线规，该 GET 由任务中心独立查证身份读取，Worker 不注册或调用业务入站。
type EvidenceSource interface {
	Read(context.Context, inputRunKey) (Evidence, error)
}

// 结论只含已证状态、容量状态、原后端与 UID，不伪造额外事实。
// ExecutionPermit 恒为 false：证据读取从不授执行许可。
// EvidenceVerdict 只登记组合核验结论；EvidencePermit 恒不授执行许可。
type EvidenceVerdict struct {
	State            string
	CapacityState    string
	Backend          string
	InstanceUID      string
	CapacityReleased bool
	ExecutionPermit  bool
}

// 按原坐标读取并核对组合；503、超时、错绑与非法证据统一收敛 503002。
// 失败时返回零值结论，不推为未写、已完成、已创建或 NEVER_CREATED。
// 同步错误的状态等式沿用 specconst.StatusOf，不另行改写 HTTP 状态。
// VerifyDeploymentEvidence 按原坐标读取并核对 13 必填与 if/then 组合。
// 503、超时、证据不匹配与非法证据都返回 503002 正式依赖错误并保持关闭。
func VerifyDeploymentEvidence(ctx context.Context, src EvidenceSource, scope Scope,
	key inputRunKey) (EvidenceVerdict, error) {
	if src == nil || !scope.Valid() || !runKeyValid(key) {
		return EvidenceVerdict{}, withCause(ErrUnavailable, errEvidenceMismatch)
	}
	e, err := src.Read(ctx, key)
	if err != nil {
		// 权威不可用不能推成 UNKNOWN、NEVER_CREATED 或无实例事实。
		return EvidenceVerdict{}, withCause(ErrUnavailable, err)
	}
	if !e.valid() || !e.matches(scope, key) {
		return EvidenceVerdict{}, withCause(ErrUnavailable, errEvidenceMismatch)
	}
	return verdictOf(e), nil
}

// 容量释放只认 capacity_state=RELEASED 与独立 capacity_evidence_ref。
// 停止或未创建证明不替代独立容量证明，证据读取也不开放业务出站。
// verdictOf 把已核验事实投影为结论；容量释放只认独立 capacity_evidence_ref。
func verdictOf(e Evidence) EvidenceVerdict {
	v := EvidenceVerdict{State: e.State, CapacityState: e.CapacityState}
	if e.Backend != nil {
		v.Backend = *e.Backend
	}
	if e.InstanceUID != nil {
		v.InstanceUID = *e.InstanceUID
	}
	// 停止或未创建证明不能替代独立容量证明；证据读取也不授执行许可。
	v.CapacityReleased = e.CapacityState == CapacityReleased && e.CapacityEvidenceRef != nil
	v.ExecutionPermit = false
	return v
}
