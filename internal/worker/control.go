package worker

// 本文件承接 HWRC-01 与 HWRC-05：执行控制决定的线规解码、原 run_key 绑定、
// 连续 revision 投递、CLOSE 永久优先与「控制受理不等于生效」的分离状态；
// 末尾实现唯一结束路径四步编排、独立停止证据与并发停止路径。
// 字段名、枚举与条件必填取自部署证据 OpenAPI 评审稿和 Worker API §4.3；
// 技术方案定行为，代码只作适配，不新增协议字段，也不启用候选时间档。
// 90 秒保守基准、40 秒保护上界与 20/40 秒时间档均为 GATE_PENDING 候选。

//
// 线规对照（HWRC-01）：
// 评审稿 PUT /worker-execution-control 的 description 规定首版本为 1、许可版本须连续、
// CLOSE 允许跨版本且永久优先；按原坐标及 revision 幂等，先持久化再受理。
// 分别保留最后已应用的 PREPARE 创建资格与 EXECUTE 决定，二者不互相刷新。
// EXECUTE 在绑定本地唯一不可变实例前仅待应用，原创建许可过期后独立封闭。
// 同版本同内容重投不重新执行；控制投递不持业务写锁，也不依赖 Worker 在线。
// Worker API §4.3.3 的「投递与幂等」「创建门禁」「生效记录」逐条在此适配。
//
// 线规对照（HWRC-05）：
// 技术方案 §2.2 第一步要求关闭新模型/工具调用准入，取消、失租、超时、进程退出
// 或通道异常同时中止在途连接；第二步验证原实例进程树、网络隔离及回收事实。
// 第三步要求现时报告权、有效租约且意图明确；第四步由任务中心裁决恢复。
// Worker journal、Pod 对象消失、删除受理、退出码均不能单独出证。
// 证据未保全或容量未证时不破坏原证据、不释放、不在原围栏另建。
// CANCEL 或明确撤权立即封闭，不等下次轮询或续租；进程组清理只是尽力而为。
//
import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 三态决定与后端枚举取自评审稿 Control；许可首版 revision 固定为 1。
// Evidence.backend 另允许 null，由证据侧单独判定，控制侧不放宽。
const (
	DecisionPrepare = "PREPARE"
	DecisionExecute = "EXECUTE"
	DecisionClose   = "CLOSE"

	BackendDockerGvisor     = "DOCKER_GVISOR"
	BackendKubernetesGvisor = "KUBERNETES_GVISOR"

	FirstControlRevision int64 = 1
)

// 线规来源为 openapi.worker-deployment-evidence-v1-review.yaml 的 Control。
// Worker API §4.3.1 的请求参数表与评审稿一一对应，不增加字段。
// 投递标识为「原 run_key 加递增 revision」，首版固定为 1 且许可后续连续。
// CLOSE 允许跨版本且永久优先；控制受理不等于门禁生效。
// Control 的 12 个必填字段与 2 个条件字段，顺序与评审稿 required 一致。
// if/then：CLOSE 禁止两个条件字段，PREPARE 与 EXECUTE 必须同时具备。
var (
	controlRequired = [...]string{
		"tenant_id", "environment_ref", "lane_ref", "worker_ref", "registration_ref",
		"backend", "task_id", "attempt_id", "claim_id", "epoch", "revision", "decision",
	}
	controlConditional  = [...]string{"expires_at", "effective_until"}
	controlBackendEnums = [...]string{BackendDockerGvisor, BackendKubernetesGvisor}
	decisionEnums       = [...]string{DecisionPrepare, DecisionExecute, DecisionClose}
)

// 每个拒绝原因都是已登记六位码、可安全展示描述与可诊断原因链。
// 同步错误满足 floor(code/1000)==HTTP，判定沿用 specconst.StatusOf。
// 不使用裸文本错误，也不自行占用 504 段或其它未登记编号。
// 拒绝哨兵统一由登记码包构造：码、可安全展示描述与原因链都不离开层间错误。
var (
	errControlShape    = specconst.Fail(specconst.CodeInvalidStructure, "执行控制决定结构不合法", nil)
	errControlFields   = specconst.Fail(specconst.CodeInvalidParameter, "控制决定必填或条件字段不合法", nil)
	errControlSequence = specconst.Fail(specconst.CodeStateConflict, "控制决定版本缺序或重复", nil)
	errControlClosed   = specconst.Fail(specconst.CodeStateConflict, "控制决定已永久封闭", nil)
	errControlUnbound  = specconst.Fail(specconst.CodeStateConflict, "原实例 UID 尚未绑定", nil)
	errEndPathUnknown  = specconst.Fail(specconst.CodeStateConflict, "独立停止或回收事实未证实", nil)
	errStopFactsAbsent = specconst.Fail(specconst.CodeStateConflict, "进程树、网络隔离或回收事实不可证", nil)
)

// 结构体 json 标签即评审稿字段名，严格解码拒绝重复键、未知字段与尾随数据。
// 条件字段的指针语义只用于区分「未提供」与显式 null，不是新增报文字段。
// expires_at 表示原租约截止，effective_until 表示实际许可截止。
// ControlDecision 是 PUT /internal/v1/worker-execution-control 的请求体线规。
// 条件字段用指针区分「未提供」与显式 null；additionalProperties:false 由严格解码保证。
type ControlDecision struct {
	TenantID        string     `json:"tenant_id"`
	EnvironmentRef  string     `json:"environment_ref"`
	LaneRef         string     `json:"lane_ref"`
	WorkerRef       string     `json:"worker_ref"`
	RegistrationRef string     `json:"registration_ref"`
	Backend         string     `json:"backend"`
	TaskID          string     `json:"task_id"`
	AttemptID       string     `json:"attempt_id"`
	ClaimID         string     `json:"claim_id"`
	Epoch           int64      `json:"epoch"`
	Revision        int64      `json:"revision"`
	Decision        string     `json:"decision"`
	ExpiresAt       *time.Time `json:"expires_at,omitempty"`
	EffectiveUntil  *time.Time `json:"effective_until,omitempty"`
}

// 取值校验逐项落实评审稿 required、enum、Epoch 上界与期限关系。
// 决定枚举不接受 OPEN 等历史形状，后端不接受本机开发档或候选后端。
// effective_until 不得晚于 expires_at；不从回执到达时刻重算许可。
// 90 秒保守基准、40 秒保护上界与 20/40 秒档均为候选，默认不启用。
// 任何未知或缺失都失败关闭，不补默认值、不放宽到最新登记。
// valid 核对 12 必填取值、枚举、Epoch 上界与「effective_until 不得晚于 expires_at」。
// 不从回执到达时间重算许可，也不在此启用 90 秒基准或 40 秒保护上界候选。
func (c ControlDecision) valid() bool {
	if !slices.Contains(decisionEnums[:], c.Decision) ||
		!slices.Contains(controlBackendEnums[:], c.Backend) {
		return false
	}
	// Id 只是 minLength=1 的不透明字符串，不套用句柄正则。
	for _, v := range []string{c.TenantID, c.EnvironmentRef, c.LaneRef, c.WorkerRef,
		c.RegistrationRef, c.TaskID, c.AttemptID, c.ClaimID} {
		if !schemaID(v) {
			return false
		}
	}
	// epoch 与 revision 共用 Epoch 的安全整数上界，不接受浮点或零值。
	if c.Epoch < 1 || c.Epoch > maxEpoch || c.Revision < 1 || c.Revision > maxEpoch {
		return false
	}
	if c.Decision == DecisionClose {
		return c.ExpiresAt == nil && c.EffectiveUntil == nil
	}
	if c.ExpiresAt == nil || c.EffectiveUntil == nil ||
		c.ExpiresAt.IsZero() || c.EffectiveUntil.IsZero() {
		return false
	}
	return !c.EffectiveUntil.After(*c.ExpiresAt)
}

// run_key 四字段来自技术方案 §3「统一执行围栏」，不按名称或最新登记定位。
// 同一坐标的投递、证据、Inspect 与停止均复用该原绑定。
// runKey 由原坐标四字段构成投递标识，不新增字段、不按名称或最新登记定位。
func (c ControlDecision) runKey() inputRunKey {
	return inputRunKey{Task: c.TaskID, Attempt: c.AttemptID, Claim: c.ClaimID, Epoch: c.Epoch}
}

// 同版本同内容重投返回原受理事实，不重新执行、不延时。
// 异参或期限漂移必须拒绝，避免以重投放宽已登记的许可。
// same 用于「同版本同内容重投不重新执行」；期限按绝对时刻比较。
func (c ControlDecision) same(o ControlDecision) bool {
	if c.TenantID != o.TenantID || c.EnvironmentRef != o.EnvironmentRef ||
		c.LaneRef != o.LaneRef || c.WorkerRef != o.WorkerRef ||
		c.RegistrationRef != o.RegistrationRef || c.Backend != o.Backend ||
		c.TaskID != o.TaskID || c.AttemptID != o.AttemptID || c.ClaimID != o.ClaimID ||
		c.Epoch != o.Epoch || c.Revision != o.Revision || c.Decision != o.Decision {
		return false
	}
	return sameControlTime(c.ExpiresAt, o.ExpiresAt) && sameControlTime(c.EffectiveUntil, o.EffectiveUntil)
}

// null 与缺失按评审稿 if/then 同等对待，但拒绝任一方的期限前进。
// 绝对时刻用 Equal 比较，不受本地时区展示影响。
// sameControlTime 把 null 与缺失等同处理，但拒绝任意一方的期限漂移。
func sameControlTime(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(*b)
}

// 先按 required 核对 12 必填，再拒绝 additionalProperties 之外的字段。
// CLOSE 的 then 分支禁止 expires_at 与 effective_until 两者出现。
// 其余决定的 else 分支要求两项条件字段都存在且不为 null。
// 重复键由 strict 的令牌扫描阻断，此处不静默折叠字段集合。
// controlFields 核对必填集合、禁止未知字段与 if/then 的条件期限，不补默认值。
func controlFields(fields map[string]json.RawMessage) bool {
	for _, name := range controlRequired {
		if _, ok := fields[name]; !ok {
			return false
		}
	}
	for name := range fields {
		if !slices.Contains(controlRequired[:], name) && !slices.Contains(controlConditional[:], name) {
			return false
		}
	}
	var decision string
	if json.Unmarshal(fields["decision"], &decision) != nil {
		return false
	}
	if decision == DecisionClose {
		_, exp := fields["expires_at"]
		_, eff := fields["effective_until"]
		return !exp && !eff
	}
	if !slices.Contains(decisionEnums[:], decision) {
		return false
	}
	for _, name := range controlConditional {
		v, ok := fields[name]
		if !ok || string(v) == "null" {
			return false
		}
	}
	return true
}

// 解码失败统一按 400001 结构错误返回，并把底层原因挂在原因链上。
// 结构合法不代表授权：受理回执不等于门禁已开启、停止或容量回收。
// DecodeControlDecision 严格解码并核验 12 必填、条件字段与 if/then 组合。
// 拒绝重复键、未知字段、坏枚举与期限倒置；错误带登记码与原因链。
func DecodeControlDecision(raw []byte) (ControlDecision, error) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || !controlFields(fields) {
		return ControlDecision{}, withCause(errControlShape, errControlFields)
	}
	var c ControlDecision
	if e := strict(raw, &c); e != nil {
		return ControlDecision{}, withCause(errControlShape, e)
	}
	if !c.valid() {
		return ControlDecision{}, withCause(errControlShape, errControlFields)
	}
	return c, nil
}

// 快照字段是本地可观察状态，不写入任务中心、证据或成果报文。
// 表驱动测试据此断言拒绝后的状态与副作用，不把快照当权威事实。
// ControlSnapshot 是控制受理与生效分离后的可观察状态，供表驱动断言副作用。
type ControlSnapshot struct {
	Key             inputRunKey
	LastRevision    int64
	LastDecision    string
	AppliedRevision int64
	AppliedDecision string
	PrepareRevision int64
	ExecuteRevision int64
	InstanceUID     string
	Bound           bool
	Closed          bool
	Sealed          bool
	EgressClosed    bool
	PendingExecute  bool
	StopRequested   bool
}

// 全部可变状态由互斥锁保护，便于覆盖并发停止与撤权路径。
// 分别保留最后已应用的 PREPARE 创建资格与 EXECUTE 决定，互不覆盖。
// ControlDelivery 是单围栏上的投递状态：受理不等于生效，CLOSE 永久优先。
// Sealed 表示缺序/重复/乱序后的许可封闭，只允许后续 CLOSE，不复活原许可。
type ControlDelivery struct {
	mu               sync.Mutex
	key              inputRunKey
	bound            bool
	instanceUID      string
	closed, sealed   bool
	egressClosed     bool
	stopRequested    bool
	lastRevision     int64
	appliedRevision  int64
	lastDecision     string
	appliedDecision  string
	prepare, execute *ControlDecision
	pending          *ControlDecision
	lastContent      ControlDecision
	lastContentSet   bool
	delivered        []ControlDecision
}

// 绑定唯一原 run_key；异键投递一律拒绝，不换键、不新建第二实例。
// NewControlDelivery 绑定唯一原 run_key，后续异键投递一律拒绝。
func NewControlDelivery(key inputRunKey) *ControlDelivery {
	return &ControlDelivery{key: key}
}

// 受理顺序：严格解码 → 原键绑定 → 封闭态裁决 → CLOSE 优先 → 许可连续性。
// 拒绝时返回当前快照，调用方可据此核对状态与投递台账未被改写。
// Deliver 解码并按原 run_key、连续 revision 与 CLOSE 优先受理；拒绝不产生许可副作用。
func (d *ControlDelivery) Deliver(raw []byte) (ControlSnapshot, error) {
	c, err := DecodeControlDecision(raw)
	if err != nil {
		return ControlSnapshot{}, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.key != c.runKey() {
		return d.snapshot(), withCause(errControlSequence, errControlClosed)
	}
	if d.closed || d.sealed {
		return d.deliverAfterSeal(c)
	}
	if c.Decision == DecisionClose {
		return d.deliverClose(c)
	}
	return d.deliverLicense(c)
}

// 已关闭或缺序封闭后只投 CLOSE，且 CLOSE 仍允许越过缺失版本。
// 同版本同内容重投不追加台账；同版本异参按 409001 段拒绝。
// 清除 PREPARE 创建资格与 EXECUTE 决定，确保不复活原执行许可。
// deliverAfterSeal 落实「已关闭后只投 CLOSE」；跨版本 CLOSE 仍受理，许可一律拒绝。
func (d *ControlDelivery) deliverAfterSeal(c ControlDecision) (ControlSnapshot, error) {
	if c.Decision != DecisionClose || c.Revision < d.lastRevision {
		return d.snapshot(), withCause(errControlSequence, errControlClosed)
	}
	if c.Revision == d.lastRevision {
		// 同版本同内容重投返回原受理事实，不重新执行；异参仍拒绝。
		if d.lastContentSet && c.same(d.lastContent) {
			return d.snapshot(), nil
		}
		return d.snapshot(), withCause(errControlSequence, errControlSequence)
	}
	d.accept(c)
	d.closed, d.egressClosed = true, true
	d.prepare, d.execute, d.pending = nil, nil, nil
	return d.snapshot(), nil
}

// CLOSE 永久优先：立即封闭出站并置停止请求，不等待下一轮轮询或续租。
// 旧版本或重复 CLOSE 拒绝；无实例时同样只保留不可逆封闭事实。
// deliverClose 落实 CLOSE 永久优先且立即封闭出站，不等下一轮轮询或续租。
func (d *ControlDelivery) deliverClose(c ControlDecision) (ControlSnapshot, error) {
	if d.lastContentSet && c.Revision <= d.lastRevision {
		return d.snapshot(), withCause(errControlSequence, errControlClosed)
	}
	d.accept(c)
	d.closed, d.egressClosed, d.stopRequested = true, true, true
	// 关闭后不再恢复原执行许可，PREPARE 创建资格与 EXECUTE 决定一并清除。
	d.prepare, d.execute, d.pending = nil, nil, nil
	return d.snapshot(), nil
}

// 首版必须是 1；已受理后只接受 lastRevision+1 的连续许可。
// 缺序、乱序或重复：拒绝许可、立即封闭出站并永久封闭后续许可。
// 只允许按原版本补投 CLOSE，不因迟到许可恢复原执行资格。
// EXECUTE 先到且原 UID 未绑定时仅登记 PENDING，不刷新创建资格。
// deliverLicense 落实首版 1、后续连续；缺序、乱序或重复立即封闭出站并拒绝许可。
func (d *ControlDelivery) deliverLicense(c ControlDecision) (ControlSnapshot, error) {
	want := FirstControlRevision
	if d.lastContentSet {
		want = d.lastRevision + 1
	}
	if c.Revision != want {
		d.sealed, d.egressClosed = true, true
		d.pending = nil
		return d.snapshot(), withCause(errControlSequence, errControlSequence)
	}
	d.accept(c)
	switch c.Decision {
	case DecisionPrepare:
		// 分别保留最后已应用的 PREPARE 创建资格与 EXECUTE 决定。
		d.prepare = &c
	case DecisionExecute:
		d.execute = &c
		// EXECUTE 先到且原 UID 未绑定仅 PENDING；不刷新创建资格、不回退 PREPARE。
		if !d.bound {
			d.pending = &c
		}
	}
	return d.snapshot(), nil
}

// accept 只登记受理事实，绝不推进生效记录。
// 生效由可信 Inspect 的实际应用记录单独出具，符合「控制受理≠生效」。
// accept 只登记受理事实；生效记录必须由可信 Inspect 单独推进。
func (d *ControlDelivery) accept(c ControlDecision) {
	d.lastRevision, d.lastDecision = c.Revision, c.Decision
	d.lastContent, d.lastContentSet = c, true
	d.delivered = append(d.delivered, c)
}

// 原不可变实例 UID 一旦绑定不可改写；PENDING 仍需可信 Inspect 才生效。
// 已封闭或 UID 不一致时拒绝，不按可复用名称替换原对象。
// BindInstanceUID 由可信 Ensure 的原对象绑定；绑定后不可改写，仍不产生生效记录。
func (d *ControlDelivery) BindInstanceUID(uid string) (ControlSnapshot, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.sealed || !schemaID(uid) || (d.bound && d.instanceUID != uid) {
		return d.snapshot(), withCause(errControlSequence, errControlUnbound)
	}
	d.bound, d.instanceUID = true, uid
	return d.snapshot(), nil
}

// 只有绑定原 UID、版本为最新受理版本且决定一致的观察可推进生效。
// 生效记录不延长许可期限，也不刷新 PREPARE 创建资格。
// ApplyEffective 只由可信 Inspect 的实际应用记录推进生效；控制受理绝不调用它。
func (d *ControlDelivery) ApplyEffective(rev int64, decision string) (ControlSnapshot, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.sealed || !d.bound || !d.lastContentSet ||
		rev != d.lastRevision || decision != d.lastDecision {
		return d.snapshot(), withCause(errControlSequence, errControlUnbound)
	}
	d.appliedRevision, d.appliedDecision = rev, decision
	if decision == DecisionExecute {
		d.pending = nil
	}
	return d.snapshot(), nil
}

// CANCEL 或明确撤权立即封闭出站并请求停止，不等下次轮询或续租。
// 许可同时封闭，之后只接受 CLOSE；在途连接由唯一结束路径中止。
// Revoke 处理 CANCEL 或明确撤权：立即封闭出站并请求停止，不等轮询或续租。
// 许可同时封闭，后续只允许 CLOSE，不因迟到许可恢复原执行资格。
func (d *ControlDelivery) Revoke() ControlSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.sealed, d.egressClosed, d.stopRequested = true, true, true
	d.pending = nil
	return d.snapshot()
}

// 三态白名单固定为 PREPARE/EXECUTE/CLOSE；未知决定一律失败关闭。
// 已封闭态只保留 CLOSE，避免以 SDK 请求或本地状态放通许可。
// OutboundDecisionAllowed 核对「已关闭后只投 CLOSE」；未知决定一律拒绝。
func (d *ControlDelivery) OutboundDecisionAllowed(decision string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.sealed {
		return decision == DecisionClose
	}
	return slices.Contains(decisionEnums[:], decision)
}

// 只反映控制侧的生效与封闭状态，不替代独立门禁条件。
// 围栏、最新有效版本与期限仍须由 EgressGate 逐项核验。
// EgressAllowed 只反映生效记录与出站封闭；独立门禁条件另由 EgressGate 核验。
func (d *ControlDelivery) EgressAllowed() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.bound && !d.closed && !d.sealed && !d.egressClosed &&
		d.appliedDecision == DecisionExecute && d.appliedRevision == d.lastRevision
}

// 返回台账副本，避免调用方写穿登记表或伪造受理事实。
// Deliveries 返回受理台账副本，供断言拒绝后无投递副作用。
func (d *ControlDelivery) Deliveries() []ControlDecision {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]ControlDecision(nil), d.delivered...)
}

// 对外查询一律加锁；持锁内部的 snapshot 不重复加锁。
// Snapshot 返回加锁后的状态；snapshot 仅供持锁内部调用。
func (d *ControlDelivery) Snapshot() ControlSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.snapshot()
}

// 快照只登记已存在的决定引用，未绑定 UID 或版本不得补造。
func (d *ControlDelivery) snapshot() ControlSnapshot {
	s := ControlSnapshot{
		Key: d.key, LastRevision: d.lastRevision, LastDecision: d.lastDecision,
		AppliedRevision: d.appliedRevision, AppliedDecision: d.appliedDecision,
		InstanceUID: d.instanceUID, Bound: d.bound, Closed: d.closed, Sealed: d.sealed,
		EgressClosed: d.egressClosed, PendingExecute: d.pending != nil,
		StopRequested: d.stopRequested,
	}
	if d.prepare != nil {
		s.PrepareRevision = d.prepare.Revision
	}
	if d.execute != nil {
		s.ExecuteRevision = d.execute.Revision
	}
	return s
}

// 技术方案 §2.2 的四步是本文件编排的唯一依据：封闭准入与在途、
// 独立核验进程树/网络隔离/回收事实、有条件报告、交任务中心恢复。
// 删除请求受理、退出码、SDK 返回或对象消失都不构成停止证明。
// 唯一结束路径四步：关闭新准入并中止在途 → 独立核验 → 有条件报告 → 交任务中心恢复。
// 进程组清理只是尽力而为，不进入独立核验端口，也不宣称 SDK 后代已结束。
const (
	endStepAdmission = iota + 1
	endStepVerify
	endStepReport
	endStepHandoff
	endStepDone
)

// 三项事实必须由可信运行时分别出具，Worker journal 与本地信号不得代证。
// 进程组清理的尽力而为结果不进入该端口，也不宣称 SDK 后代已结束。
// StopFacts 是独立可信运行时对进程树退出、网络隔离与回收事实的只读核验端口。
type StopFacts interface {
	ProcessTreeExited(context.Context, inputRunKey) (bool, error)
	NetworkIsolated(context.Context, inputRunKey) (bool, error)
	ReclaimConfirmed(context.Context, inputRunKey) (bool, error)
}

// Verdict 沿用评审稿 state 枚举：未独立证明记 UNKNOWN，证明成立记 STOPPED。
// RestartBlocked 表示阻断重启；恢复决定仍只由任务中心给出。
// EndPathSnapshot 是四步编排的可观察状态；Verdict 只取评审稿 UNKNOWN/STOPPED。
type EndPathSnapshot struct {
	Step             int
	Verdict          string
	EgressClosed     bool
	StopRequested    bool
	InFlightAborted  bool
	ReportAllowed    bool
	HandedOff        bool
	RestartBlocked   bool
	BestEffortSignal bool
	StopTransitions  int
}

// transitions 只记录第一步的状态转移次数，用于并发停止路径的幂等断言。
// EndPath 收敛唯一结束路径，全部状态由互斥锁保护，支持并发停止路径。
type EndPath struct {
	mu                          sync.Mutex
	step                        int
	verdict                     string
	egressClosed, stopRequested bool
	inFlightAborted             bool
	reportAllowed, handedOff    bool
	bestEffortSignal            bool
	transitions                 int
}

// 初始状态即 UNKNOWN，不把「已发出停止信号」当成完成证据。
// NewEndPath 从第一步开始，未独立证明前 Verdict 固定为 UNKNOWN。
func NewEndPath() *EndPath {
	return &EndPath{step: endStepAdmission, verdict: EvidenceUnknown}
}

// 关闭新模型/工具调用准入并中止在途连接，保留原调用标识。
// 并发调用只允许一次状态转移，避免重复停止或重复报告。
// CloseAdmission 是第一步：关闭新准入并中止在途；CANCEL/撤权立即调用，不等轮询。
// 并发调用只允许一次状态转移，避免重复停止或重复报告。
func (p *EndPath) CloseAdmission() EndPathSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.step < endStepVerify {
		p.step, p.transitions = endStepVerify, p.transitions+1
	}
	p.egressClosed, p.stopRequested, p.inFlightAborted = true, true, true
	return p.snapshot()
}

// 只记录尽力而为的进程组信号；不改写 Verdict、不允许报告或重启。
// RecordProcessGroupSignal 只记录尽力而为的信号结果，不改变独立核验结论。
func (p *EndPath) RecordProcessGroupSignal() EndPathSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.bestEffortSignal = true
	return p.snapshot()
}

// 独立核验在锁外调用窄端口，避免回调死锁；结论写入时再加锁裁决。
// 任一事实不可证记 UNKNOWN 并阻断重启；权威不可用按 503002 返回。
// 已完成报告的步骤不因重复核验回退，防止迟到事实改写结论。
// VerifyIndependent 是第二步：独立核验进程树、网络隔离与回收事实。
// 任一事实不可证即记 UNKNOWN 并阻断重启；权威不可用按 503002 正式依赖错误返回。
func (p *EndPath) VerifyIndependent(ctx context.Context, facts StopFacts, key inputRunKey) (string, error) {
	p.mu.Lock()
	ready := p.step >= endStepVerify && p.step < endStepReport
	p.mu.Unlock()
	if !ready || facts == nil {
		return EvidenceUnknown, withCause(errEndPathUnknown, errStopFactsAbsent)
	}
	ok, err := verifyStopFacts(ctx, facts, key)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.step >= endStepReport {
		return p.verdict, nil
	}
	if err != nil {
		p.verdict = EvidenceUnknown
		return p.verdict, err
	}
	if !ok {
		p.verdict = EvidenceUnknown
		return p.verdict, withCause(errEndPathUnknown, errStopFactsAbsent)
	}
	p.verdict, p.step = EvidenceStopped, endStepReport
	return p.verdict, nil
}

// 三项检查按固定顺序调用，任一错误带码收敛为正式依赖错误。
// 事实不足返回 ok=false，由编排层记为 UNKNOWN 而非确定停止。
// verifyStopFacts 逐项调用独立端口；任一错误带码收敛，事实不足不伪造结论。
func verifyStopFacts(ctx context.Context, facts StopFacts, key inputRunKey) (bool, error) {
	checks := []func(context.Context, inputRunKey) (bool, error){
		facts.ProcessTreeExited, facts.NetworkIsolated, facts.ReclaimConfirmed,
	}
	for _, check := range checks {
		ok, err := check(ctx, key)
		if err != nil {
			return false, withCause(ErrUnavailable, err)
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

// 新结果报告要求原租约有效、现时报告权且意图明确。
// UNKNOWN 不提交领域结果，也不伪造成功引用或终态回执。
// ConditionalReport 是第三步：只在独立证明成立时允许报告，UNKNOWN 不提交领域结果。
func (p *EndPath) ConditionalReport() (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.step != endStepReport || p.verdict != EvidenceStopped {
		return false, withCause(errEndPathUnknown, errStopFactsAbsent)
	}
	p.reportAllowed, p.step = true, endStepHandoff
	return true, nil
}

// 恢复判断归任务中心；Worker 不自动重启、不启用 Job 重试。
// 新领取须使用全新 run_key、实例、会话、工作区与凭据。
// HandOffToTaskCenter 是第四步：交任务中心恢复，不自动重启、不启用 Job 重试。
func (p *EndPath) HandOffToTaskCenter() (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.step != endStepHandoff || !p.reportAllowed {
		return false, withCause(errEndPathUnknown, errStopFactsAbsent)
	}
	p.handedOff, p.step = true, endStepDone
	return true, nil
}

// 并发停止路径可随时读取快照，不阻塞核验端口调用。
// Snapshot 返回加锁后的编排状态；snapshot 仅供持锁内部调用。
func (p *EndPath) Snapshot() EndPathSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.snapshot()
}

// 重启阻断在 UNKNOWN 时恒为真；证明成立后仍无本地重启入口。
func (p *EndPath) snapshot() EndPathSnapshot {
	return EndPathSnapshot{
		Step: p.step, Verdict: p.verdict, EgressClosed: p.egressClosed,
		StopRequested: p.stopRequested, InFlightAborted: p.inFlightAborted,
		ReportAllowed: p.reportAllowed, HandedOff: p.handedOff,
		BestEffortSignal: p.bestEffortSignal,
		// 未独立证明时阻断重启；证明后仍只交任务中心恢复，本组件不提供重启入口。
		RestartBlocked: p.verdict != EvidenceStopped, StopTransitions: p.transitions,
	}
}
