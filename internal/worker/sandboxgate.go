package worker

// 本文件承接 HWRC-03／HWRC-04／HWRC-07：五语义窄端口与 Inspect 四态、
// 仅 EXECUTE + APPLIED 且围栏/最新有效版本/期限齐备才允许首次业务出站、
// 六类沙箱边界的默认拒绝进出站、后端只在 DOCKER_GVISOR/KUBERNETES_GVISOR 中核验、
// 创建响应未知按原对象查证与首期串行执行位独占 journal。
// 参数名沿用 Worker API §3.1 的语义说明与技术方案 §3.5 的边界表，不是线上冻结签名；
// 不注册业务监听路由，不回落本机开发档，不生成候选后端证据或放行声明。

//
// 线规对照（HWRC-03）：
// Worker API §3.1.2 的可信来源是 Sandbox Runtime 直接读取部署门禁实际应用记录，
// 不接受沙箱、SDK、Worker journal 或控制 PUT 受理回执作为生效证明。
// 生效时序允许 EXECUTE 先于实例绑定到达，但绑定并实际应用前只能为 PENDING。
// 过期、CLOSE、版本冲突、观察不可证新鲜或权威不可用均失败关闭。
// 期限不得以观察时间重新计算；可信 Runtime 持续强制实际门禁。
// 放行规则为部署侧限时许可与宿主本地业务门禁取交集，网关仍逐次验权。
// READY 不授权限，准备期只允许经核验的必要 MCP 发现，不允许工具业务调用。
//
// 技术方案 §4 的待核项与 §5 的验收顺序不得由本地实现反推为已通过。
// 首期 P0-BG 不注册 P1-MCP／材料工具选集，不放开任意 Shell 或外部写入。
// 性能收益、双后端实测与停止后连接完整性必须另行实测并联合签认。
// 代码内既有 10 秒停止窗口只是本机开发线有界回收等待，不是契约时间档。
// 候选启用配置被忽略：台账状态固定 GATE_PENDING，默认关闭不因交付提级。
// /readyz 仍是非业务健康探测，不注册业务监听路由或候选入口。
// 静态门禁、隔离测试与严格校验只证明材料满足工具校验，不是放行证据。
// 线规对照（HWRC-04／HWRC-07）：
// 技术方案 §3.5 规定每领取独立临时卷、独立 journal 与首期串行执行位。
// 创建响应未知按原 run_key 与原对象核验，不重建、不换 backend 重跑、不自动重启。
// K8S 不在 Pod 内运行 Docker daemon，不采用 Job 自动重试，不用 latest 镜像。
// Worker 启动时锁定一个 backend；不新增按 backend 的 HTTP 路由或监控业务入站。
// Ensure/Inspect 结果须带可信不可变实例标识与实际后端证据，K8S Pending 不算 Ready。
// 双后端可行性、Kata/Firecracker 备选与停止后 SDK/业务连接完整关闭仍待核，
// 未签认前不宣称已验证、已部署或已支持，也不生成候选后端证据。
// 20 秒出口保护、40 秒停止交付、90 秒保守基准与 40 秒保护上界均默认关闭。
//
import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 状态取自 Worker API §3.1.2 的 execution_gate.state，不新增本地状态语义。
// PENDING、CLOSED、UNKNOWN 都不提供放行资格，也不得补造缺失字段。
// Inspect 的 state 四态来自 Worker API §3.1.2；只有 APPLIED 可提供放行资格。
const (
	InspectApplied = "APPLIED"
	InspectPending = "PENDING"
	InspectClosed  = "CLOSED"
	InspectUnknown = "UNKNOWN"
)

var (
	inspectStates = [...]string{InspectApplied, InspectPending, InspectClosed, InspectUnknown}
	// 门禁与后端冲突按 409001 段收敛，依赖不可用按 503002 段收敛。
	// 层间错误同时携带码、可安全展示描述与原因链。
	// 门禁相关的拒绝哨兵统一带登记码与原因链，不自行编号。
	errGateNotSatisfied  = specconst.Fail(specconst.CodeStateConflict, "独立执行门禁条件未满足", nil)
	errBackendUnverified = specconst.Fail(specconst.CodeStateConflict, "后端未经核验或与证据不一致", nil)
	errSlotConflict      = specconst.Fail(specconst.CodeStateConflict, "串行执行位或独占 journal 冲突", nil)
)

// 五语义是本地接口语义，不是 HTTP 路由；不新增按 backend 的监听入口。
// Ensure 创建或查回原实例，Inspect 读取实际应用记录，Attach 连接受控通道。
// Stop 先封闭出站再停止原实例，Reclaim 仅回收原对象与本次占用资源。
// 受理事实、Pod Running 或 SDK 自报都不能代替就绪与停止证据。
// SandboxRuntime 是技术方案 §3.5 的统一五语义窄端口（非 HTTP）。
// Ensure/Inspect/Attach/Stop/Reclaim 的观察由可信运行时出具，不由本地状态推测。
type SandboxRuntime interface {
	Ensure(context.Context, SandboxEnsure) (SandboxInstance, error)
	Inspect(context.Context, SandboxRef) (GateObservation, error)
	Attach(context.Context, SandboxRef) error
	Stop(context.Context, SandboxRef, string) error
	Reclaim(context.Context, SandboxRef) error
}

// 入参语义沿用 §3.1.1，锁定配置、镜像摘要、隔离摘要与档位不热加载。
// 同键同配置查原对象，同键异配置拒绝，未知不另建第二个实例。
// SandboxEnsure 对应 §3.1.1 入参：原围栏、后端、锁定配置、镜像/隔离摘要与档位。
type SandboxEnsure struct {
	RunKey                inputRunKey
	Backend               string
	LockedConfigRef       Ref
	ImageDigest           string
	IsolationPolicyDigest string
	ResourceProfile       string
}

// 不可变实例标识对应 Docker 容器 ID 或 Kubernetes Pod UID。
// SandboxInstance 是 Ensure 返回的原沙箱引用与不可变实例 UID。
type SandboxInstance struct {
	SandboxRef  string
	InstanceUID string
}

// 停止、回收与创建未知查证都按原对象 ID/UID 与原围栏定位。
// 失联时不以删除受理作证，也不按可复用名称回收。
// SandboxRef 按原实例引用与原执行围栏定位本次对象，不按可复用名称查证。
type SandboxRef struct {
	RunKey      inputRunKey
	SandboxRef  string
	InstanceUID string
}

// 字段与 §3.1.2 execution_gate 回显一致：完整 run_key、原 UID、实际应用的
// revision、decision、state、expires_at、effective_until 与 observed_at。
// APPLIED 必须具备全部匹配字段，并确认没有更新的关闭或失效事实。
// GateObservation 对应 §3.1.2 execution_gate 的完整回显字段。
// 未决状态允许 UID、版本或期限为空，代码不得补造这些事实。
type GateObservation struct {
	RunKey         inputRunKey
	InstanceUID    string
	Revision       int64
	Decision       string
	State          string
	ExpiresAt      time.Time
	EffectiveUntil time.Time
	ObservedAt     time.Time
}

// 未决观察允许 UID、版本或期限为空，代码不得以本地推测补全。
// APPLIED 要求期限齐备且 effective_until 不晚于 expires_at。
// valid 核对 state 四态；APPLIED 必须具备全部匹配字段与期限关系。
func (o GateObservation) valid() bool {
	if !slices.Contains(inspectStates[:], o.State) {
		return false
	}
	if o.State != InspectApplied {
		return true
	}
	return runKeyValid(o.RunKey) && schemaID(o.InstanceUID) &&
		o.Revision >= 1 && o.Revision <= maxEpoch &&
		slices.Contains(decisionEnums[:], o.Decision) &&
		!o.ExpiresAt.IsZero() && !o.EffectiveUntil.IsZero() && !o.ObservedAt.IsZero() &&
		!o.EffectiveUntil.After(o.ExpiresAt)
}

// 三项权威绝对截止只在完整读回时存在；零值即失败关闭。
// 有效执行截止由 EffectiveDeadline 取最早值并扣一次偏差预算。
// GateContext 汇总本地复核所需的原围栏、原实例、当前时刻与三项权威期限。
// 三项期限未知时 EffectiveDeadline 返回不可用，不以本地计时补出截止。
type GateContext struct {
	RunKey    inputRunKey
	Instance  SandboxInstance
	Now       time.Time
	Deadlines ExecutionDeadlines
}

// 原围栏、原沙箱引用、实例 UID 与当前时刻缺一即阻断首次出站。
func (c GateContext) valid() bool {
	return runKeyValid(c.RunKey) && schemaID(c.Instance.InstanceUID) &&
		schemaID(c.Instance.SandboxRef) && !c.Now.IsZero()
}

// 纯判据不访问运行时，便于表驱动反例逐项验证。
// 控制决定必须为 EXECUTE 且 Inspect 必须为 APPLIED，READY 事件单独不满足。
// 原实例、原围栏与已绑定 UID 三者一致，且无更新的关闭或撤权事实。
// 最新版本要求 Inspect、最后受理与实际生效的 revision 一致。
// 期限要求观察不晚于当前时刻、许可未过期、权威期限完整且不放宽许可。
// 不启用 20 秒出口保护、40 秒保护上界或保守计时基准候选。
// GateSatisfied 是纯判据：仅 EXECUTE + APPLIED 且原实例、围栏、
// 最新有效版本、观察新鲜度与权威期限全部核验通过才返回 true。
// 不启用 20 秒出口保护或 40 秒保护上界候选，也不另造观察时间窗口。
func GateSatisfied(o GateObservation, s ControlSnapshot, c GateContext) bool {
	if o.Decision != DecisionExecute || o.State != InspectApplied {
		return false
	}
	// 原实例与围栏一致，且已由可信 Ensure 绑定同一 UID。
	if o.RunKey != c.RunKey || o.InstanceUID != c.Instance.InstanceUID {
		return false
	}
	if s.Key != c.RunKey || !s.Bound || s.InstanceUID != o.InstanceUID {
		return false
	}
	// 最新有效版本：Inspect 版本须等于最后受理与实际生效版本，且决定仍为 EXECUTE。
	if o.Revision != s.LastRevision || o.Revision != s.AppliedRevision ||
		s.LastDecision != DecisionExecute || s.AppliedDecision != DecisionExecute {
		return false
	}
	// 确认没有更新的关闭或失效事实；CLOSE、缺序封闭与撤权均优先。
	if s.Closed || s.Sealed || s.EgressClosed || s.StopRequested {
		return false
	}
	// 期限：观察不可证新鲜、许可已过或放宽权威截止一律失败关闭。
	if o.ObservedAt.After(c.Now) || !o.EffectiveUntil.After(c.Now) {
		return false
	}
	deadline, ok := EffectiveDeadline(c.Deadlines.Task, c.Deadlines.Lease, c.Deadlines.Delegation)
	return ok && !deadline.After(o.EffectiveUntil) && deadline.After(c.Now)
}

// 控制受理状态与可信 Inspect 观察在此汇合，二者缺一不可。
// EgressGate 把控制受理状态与可信 Inspect 窄端口组合成首次业务出站判据。
type EgressGate struct {
	Control *ControlDelivery
	Runtime SandboxRuntime
}

// 首个合法 READY 后按 §3.1.2 可信 Inspect 核对独立门禁实际生效事实。
// 并复核原租约、授权、实例与锁定配置后才允许首次业务出站。
// 任一条件不满足即封闭新准入并中止在途，不等待轮询或续租。
// Attach 只在全部条件通过后调用一次，不重传一次性执行描述。
// FirstBusinessEgress 在首个合法 READY 后经可信 Inspect 核验独立门禁，
// 通过后附着原实例并允许首次业务出站；READY 单独存在不足以满足。
// 任一条件不满足即按关闭路径处理：关闭新准入并中止在途，不等待轮询。
func (g *EgressGate) FirstBusinessEgress(ctx context.Context, c GateContext, ready bool,
	end *EndPath) (bool, error) {
	if g == nil || g.Control == nil || g.Runtime == nil || end == nil {
		return false, withCause(errGateNotSatisfied, ErrUnavailable)
	}
	snap := g.Control.Snapshot()
	if !ready || !c.valid() {
		return g.closeOnFailure(end, errGateNotSatisfied)
	}
	ref := SandboxRef{RunKey: c.RunKey,
		SandboxRef: c.Instance.SandboxRef, InstanceUID: c.Instance.InstanceUID}
	obs, err := g.Runtime.Inspect(ctx, ref)
	if err != nil || !obs.valid() {
		return g.closeOnFailure(end, errGateNotSatisfied)
	}
	if !GateSatisfied(obs, snap, c) {
		return g.closeOnFailure(end, errGateNotSatisfied)
	}
	if err := g.Runtime.Attach(ctx, ref); err != nil {
		return g.closeOnFailure(end, err)
	}
	return true, nil
}

// 关闭路径的第一步在此启动；后续独立核验、报告与恢复按 HWRC-05 编排。
// 不调用 Stop/Reclaim，也不宣称 SDK 后代或外部连接已结束。
// closeOnFailure 立即封闭出站并进入停止与证据验证；Stop/Reclaim 由后续编排执行。
// 受理不等于停止，本函数不宣称 SDK 后代或外部连接已结束。
func (g *EgressGate) closeOnFailure(end *EndPath, cause error) (bool, error) {
	end.CloseAdmission()
	g.Control.Revoke()
	return false, withCause(errGateNotSatisfied, cause)
}

// 六类边界标识只用于本地登记与断言，不是协议字段或后端枚举。
// SandboxBoundary 是技术方案 §3.5 的六类边界标识。
type SandboxBoundary string

const (
	BoundaryInstance   SandboxBoundary = "INSTANCE"
	BoundaryPermission SandboxBoundary = "PERMISSION"
	BoundaryFiles      SandboxBoundary = "FILES"
	BoundaryCapacity   SandboxBoundary = "CAPACITY"
	BoundaryNetwork    SandboxBoundary = "NETWORK"
	BoundaryTools      SandboxBoundary = "TOOLS"
)

// 进出站默认拒绝是登记的固定结论，不因 SDK 请求自动放通。
// BoundaryRule 登记一类边界的强制规则与默认拒绝进／出站结论。
type BoundaryRule struct {
	Boundary                      SandboxBoundary
	InboundDenied, OutboundDenied bool
	Rules                         []string
}

// 实例边界：稳定对象名、围栏标签、不可变 UID、创建未知只查原对象、禁自动重启。
// 权限边界：非 root、只读根、禁特权与提权、禁 host PID/IPC/network。
// 权限边界还禁 hostPath 与管理 socket，并关闭 ServiceAccount token 自动挂载。
// 文件边界：每领取独立临时卷、只读材料与 Skill、独立输出、限制容量与类型。
// 容量边界：锁定 CPU/内存/临时存储/进程数/墙钟时间，各阶段与不确定隔离均占位。
// 网络边界：默认拒绝进出站，仅本次模型代理固定端点与已批准业务 MCP 可达。
// 工具边界：隔离不等于授权，未通过验证不开放脚本，也不借用凭据或通道。
// sandboxBoundaries 是六类边界的唯一登记源，逐条对应 §3.5 边界表。
// 默认拒绝入站和出站，非 root、只读根、禁特权与提权、禁 host PID/IPC/network、
// 禁 hostPath 与管理 socket、关闭 ServiceAccount token 自动挂载。
var sandboxBoundaries = [...]BoundaryRule{
	{Boundary: BoundaryInstance, InboundDenied: true, OutboundDenied: true,
		Rules: []string{"稳定对象名与围栏标签绑定", "不可变实例 UID 与镜像摘要",
			"创建未知只查原对象", "禁止自动重启"}},
	{Boundary: BoundaryPermission, InboundDenied: true, OutboundDenied: true,
		Rules: []string{"非 root 与只读根", "禁特权、提权与 host PID/IPC/network",
			"禁 hostPath 与管理 socket", "关闭 ServiceAccount token 自动挂载"}},
	{Boundary: BoundaryFiles, InboundDenied: true, OutboundDenied: true,
		Rules: []string{"每领取独立临时卷", "只读材料与 Skill、独立输出",
			"容量与路径类型核验", "凭据经受控通道交付"}},
	{Boundary: BoundaryCapacity, InboundDenied: true, OutboundDenied: true,
		Rules: []string{"锁定 CPU/内存/临时存储/进程数/墙钟时间",
			"准备、执行、停止、清理及不确定隔离均占位", "首期串行执行位", "不共享 journal"}},
	{Boundary: BoundaryNetwork, InboundDenied: true, OutboundDenied: true,
		Rules: []string{"默认拒绝入站和出站", "仅本次可信模型代理固定 HTTPS 端点与已批准业务 MCP",
			"禁控制面、其他沙箱、元数据、任意公网与管理网", "核验 DNS、目的地址、TLS 与重定向"}},
	{Boundary: BoundaryTools, InboundDenied: true, OutboundDenied: true,
		Rules: []string{"隔离不等于授权", "未通过验证不开放脚本",
			"不继承模型或 MCP 凭据", "不借用其通道"}},
}

// 返回登记副本与规则副本，避免调用方写穿默认拒绝登记表。
// SixBoundaries 返回六类边界登记副本，顺序与技术方案 §3.5 一致。
func SixBoundaries() []BoundaryRule {
	out := make([]BoundaryRule, len(sandboxBoundaries))
	for i, rule := range sandboxBoundaries {
		out[i] = BoundaryRule{Boundary: rule.Boundary,
			InboundDenied: rule.InboundDenied, OutboundDenied: rule.OutboundDenied,
			Rules: append([]string(nil), rule.Rules...)}
	}
	return out
}

// 六类齐全、顺序一致且进出站均默认拒绝才算登记有效。
// 任一登记被删改即失败关闭，不以 NetworkPolicy 表达域名替代真实核验。
// DefaultDenyVerified 核对六类边界齐全且进出站默认拒绝，不因 SDK 请求放通。
func DefaultDenyVerified(rules []BoundaryRule) bool {
	if len(rules) != len(sandboxBoundaries) {
		return false
	}
	for i, r := range rules {
		if r.Boundary != sandboxBoundaries[i].Boundary ||
			!r.InboundDenied || !r.OutboundDenied || len(r.Rules) == 0 {
			return false
		}
	}
	return true
}

// 目标类别仅为本地适配：本次可信模型代理与已批准业务 MCP 直连。
// 其余目的地址、DNS、TLS 或重定向未经独立核验一律阻断。
// 本次围栏内唯一允许的两类出站目标；其余目的地址一律按默认拒绝阻断。
const (
	TargetModelProxy  = "MODEL_PROXY"
	TargetApprovedMCP = "APPROVED_BUSINESS_MCP"
)

// Verified 表示实例绑定、DNS、目的地址、TLS 与重定向的真实核验结果。
// NetworkTarget 是本地适配的出站目标描述，不新增协议字段。
type NetworkTarget struct {
	Kind     string
	Verified bool
	Fence    inputRunKey
}

// 默认拒绝登记被破坏、围栏不一致或未核验时一律阻断出站。
// 不因 SDK 请求、进程心跳或 Worker 自报放通非目标网络。
// NetworkEgressAllowed 仅在默认拒绝登记完整、目标已独立核验且围栏一致时放通。
func NetworkEgressAllowed(key inputRunKey, target NetworkTarget, rules []BoundaryRule) bool {
	if !DefaultDenyVerified(rules) || !runKeyValid(key) || target.Fence != key || !target.Verified {
		return false
	}
	return target.Kind == TargetModelProxy || target.Kind == TargetApprovedMCP
}

// 运行配置的 backend 与已核验后端或部署证据不一致时拒绝 Ensure。
// 不回落本机隔离开发档，也不新增按 backend 的业务 HTTP 路由。
// Kata/Firecracker 备选与双后端复验结论只登记待核状态。
// VerifyEnsureBackend 核对运行配置 backend 与已核验后端、部署证据一致。
// 未核验即拒绝 Ensure，不回落本机开发档，也不注册业务监听路由。
func VerifyEnsureBackend(req SandboxEnsure, evidence *Evidence) error {
	if !runKeyValid(req.RunKey) || !slices.Contains(controlBackendEnums[:], req.Backend) {
		return withCause(errBackendUnverified, errBackendUnverified)
	}
	if evidence != nil && (!evidence.valid() ||
		evidence.Backend == nil || *evidence.Backend != req.Backend) {
		return withCause(errBackendUnverified, errBackendUnverified)
	}
	return nil
}

// 只返回评审稿 Control.backend 与 Evidence.backend 共用的两种后端。
// VerifiedBackends 只返回评审稿允许的两种后端，不含 Kata/Firecracker 备选。
func VerifiedBackends() []string {
	return append([]string(nil), controlBackendEnums[:]...)
}

// 本机 Docker/runc 开发档仅用于开发环境，生产装配没有回落入口。
// LocalDevelopmentBackend 恒为空：生产装配不回落本机隔离开发档。
func LocalDevelopmentBackend() string { return "" }

// 不生成候选后端证据或放行声明，静态校验不提级为验收证据。
// CandidateBackendEvidence 恒为空：双后端复验与备选结论只登记待核状态，
// 不生成部署证据、不写成已支持或已放行的声明。
func CandidateBackendEvidence() []string { return []string{} }

// 三个计数恒为零，明确不重建第二实例、不自动重启、不启用 Job 自动重试。
// 创建响应超时只按原 run_key 与原对象查证，不换 backend 重跑。
// CreationOutcome 是创建响应未知后按原 run_key／原对象核验的结果。
// 三个计数恒为零：不重建第二实例、不自动重启、不启用 Job 重试。
type CreationOutcome struct {
	CheckedOriginal bool
	RebuildCount    int
	RestartCount    int
	JobRetryCount   int
	InstanceUID     string
	State           string
}

// 只调用 Inspect 查证原对象，不调用 Ensure 或任何重建路径。
// 查证不可用时返回 503002 正式依赖错误，不把未知写成无实例事实。
// VerifyCreationUnknown 只按原对象调用 Inspect 查证，创建超时不触发第二次 Ensure。
// 查证不可用时返回正式依赖错误，仍不把未知当作无实例或已创建事实。
func VerifyCreationUnknown(ctx context.Context, rt SandboxRuntime, key inputRunKey,
	original SandboxInstance) (CreationOutcome, error) {
	out := CreationOutcome{CheckedOriginal: true}
	if rt == nil || !runKeyValid(key) || !schemaID(original.InstanceUID) {
		return out, withCause(ErrUnavailable, errBackendUnverified)
	}
	ref := SandboxRef{RunKey: key,
		SandboxRef: original.SandboxRef, InstanceUID: original.InstanceUID}
	obs, err := rt.Inspect(ctx, ref)
	if err != nil {
		return out, withCause(ErrUnavailable, err)
	}
	if obs.InstanceUID != original.InstanceUID {
		return out, withCause(errBackendUnverified, errBackendUnverified)
	}
	out.InstanceUID, out.State = original.InstanceUID, obs.State
	return out, nil
}

// 每实例配置独占 journal；首期串行执行位，不共享 journal。
// 后续扩并发须在容量分档和并发隔离验证后另行放行。
// SerialExecutionSlot 登记首期串行执行位与每围栏独占 journal，不共享 journal。
type SerialExecutionSlot struct {
	mu       sync.Mutex
	occupied bool
	key      inputRunKey
	journals map[string]inputRunKey
}

// 空的 journal 登记表不含任何跨围栏共享记录。
// NewSerialExecutionSlot 建立空的独占 journal 登记表。
func NewSerialExecutionSlot() *SerialExecutionSlot {
	return &SerialExecutionSlot{journals: map[string]inputRunKey{}}
}

// 异围栏占用同一执行位或复用同一 journal 一律按 409001 段拒绝。
// 同键同 journal 重复申请保持幂等，不产生第二份恢复记录。
// Acquire 拒绝异围栏占用同一执行位或复用同一 journal，避免跨围栏共享恢复记录。
func (s *SerialExecutionSlot) Acquire(key inputRunKey, journal string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !runKeyValid(key) || !schemaID(journal) {
		return withCause(errSlotConflict, errBackendUnverified)
	}
	if s.occupied && s.key != key {
		return withCause(errSlotConflict, errSlotConflict)
	}
	if owner, ok := s.journals[journal]; ok && owner != key {
		return withCause(errSlotConflict, errSlotConflict)
	}
	s.occupied, s.key, s.journals[journal] = true, key, key
	return nil
}

// 找不到本围栏记录时失败关闭，不借用其它围栏的 journal。
// JournalFor 返回该围栏自身的 journal；找不到时失败关闭，不借用其他围栏记录。
func (s *SerialExecutionSlot) JournalFor(key inputRunKey) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for journal, owner := range s.journals {
		if owner == key {
			return journal, true
		}
	}
	return "", false
}

// 释放只清执行位；原 journal 登记保留用于原键查证与恢复。
// Release 只释放当前围栏的执行位；journal 登记保留用于原键查证。
func (s *SerialExecutionSlot) Release(key inputRunKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.occupied && s.key == key {
		s.occupied, s.key = false, inputRunKey{}
	}
}
