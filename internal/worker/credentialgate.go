package worker

// 本文件实现 HWCD-01 的 ISSUE→OPEN→EXCHANGE 门禁登记与逐请求围栏核验。
// OPEN 回执只取模型网关适配契约给出的 binding／gate_ref／state 三项，不新增报文字段。
// Worker 不保存员工令牌、不复用历史回执，也不以端口、源 IP 或 Bearer 单独作身份。
// 权威门禁未接线或当前 OPEN 未确认时一律失败关闭，返回 503002 登记码与原因链。
// 门禁只登记事实，不等于执行许可、物理发送许可或部署方实际放行证据。
// 技术方案定行为，分册与 Schema 定线规，本文件只作代码侧适配。

import (
	"context"
	"errors"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 门禁状态只登记权威契约给出的 OPEN；关闭、未决或未知都不构成放行。
const attemptGateOpenState = "OPEN"

// InvocationGateBinding 是 OPEN 回执与初始化请求共用的原四元组 binding。
// 字段名与模型网关适配契约一致，不在此发明新的关联字段。
type InvocationGateBinding struct {
	Task    string `json:"task_id"`
	Attempt string `json:"attempt_id"`
	Claim   string `json:"claim_id"`
	Epoch   int64  `json:"epoch"`
}

// InvocationGateReceipt 只登记可信网关给出的当前 OPEN 回执，不含本地推断状态。
// 历史 OPEN 快照、关闭状态或超时都不得被本地补写成权威回执。
type InvocationGateReceipt struct {
	Binding InvocationGateBinding `json:"binding"`
	GateRef string                `json:"gate_ref"`
	State   string                `json:"state"`
}

// InvocationGateAuthority 是 OPEN 事实的唯一权威读端；本地不构造 OPEN 回执。
// 同键只应返回当前状态成立时的原 OPEN 回执，历史快照不构成新动作权限。
type InvocationGateAuthority interface {
	ReadAttemptInvocationGate(context.Context, InvocationGateBinding) (InvocationGateReceipt, error)
}

// 围栏由已校验的权威读回与委托回执构造，逐请求比较时不接受部分字段匹配。
// InvocationGateFence 把受众、原四元组、锁版配置与实例通道绑定成逐请求围栏。
// InstanceProof 是宿主可信运行时给出的本地绑定引用，不是新增报文字段。
type InvocationGateFence struct {
	Scope         Scope
	Claim         Claim
	Config        Ref
	Audience      string
	TargetKind    string
	InstanceProof string
}

// 出站请求不携带员工会话、协调凭据或静态开发 token。
// OutboundRequest 描述一次业务出站的本次事实；缺任一围栏要素都不得放行。
type OutboundRequest struct {
	Fence         InvocationGateFence
	InstanceProof string
}

// 结构体字段均不导出、无 JSON 标签，不参与恢复记录序列化。
// AttemptInvocationGate 只保存内存中的本次委托、网关凭据与当前 OPEN 登记。
// 不持久化令牌，也不保留跨执行复用的历史回执或静态开发 token 兜底。
type AttemptInvocationGate struct {
	authority  InvocationGateAuthority
	fence      InvocationGateFence
	receipt    InvocationGateReceipt
	delegation *TargetDelegation
	credential GatewayCredential
	closed     bool
}

// gateUnavailable 把未接线、读失败或当前 OPEN 未确认统一收敛为 503002。
// 原因链保留底层错误，可安全展示描述只取登记表的唯一文案。
// 未确认状态不写成 403001，也不伪造网关拒绝事实。
func gateUnavailable(cause error) error {
	return specconst.Fail(specconst.CodeAuthorizationDown, "", errors.Join(ErrUnavailable, cause))
}

// gateDenied 把围栏、受众或身份不匹配收敛为 403001，不回落任何缓存凭据。
// 拒绝的原因链仍可被 errors.Is 诊断，但不会出现在错误文本或日志正文。
func gateDenied(cause error) error {
	return specconst.Fail(specconst.CodeForbidden, "", errors.Join(ErrInvalid, cause))
}

// gateExpired 把已确认过期的委托或凭据收敛为 401002，并保留原因链。
// 过期与「依赖不可用」区分选码，不把未知状态写成确定过期。
func gateExpired(cause error) error {
	return specconst.Fail(specconst.CodeExpiredCredential, "", errors.Join(ErrInvalid, cause))
}

// gateBinding 从围栏取出原四元组；不接受端口、源 IP 或令牌自报的绑定。
// 投影字段与 initializeAttemptInvocationGate 的 binding 完全一致。
func gateBinding(f InvocationGateFence) InvocationGateBinding {
	// 纪元参与围栏，跨纪元的历史回执不会投影成本次绑定。
	return InvocationGateBinding{Task: f.Claim.Task, Attempt: f.Claim.Attempt,
		Claim: f.Claim.ID, Epoch: f.Claim.Epoch}
}

// validGateFence 核对围栏自身的完整性与两个已登记目标受众。
// 作用域、原领取、锁版配置、受众与实例通道缺一不可。
// 目标受众固定为 MODEL_GATEWAY 或 MCP_GATEWAY，不接受自造受众值。
// 端口、源 IP 与 Bearer 都不在围栏字段内，不能单独构成身份。
func validGateFence(f InvocationGateFence) bool {
	if !f.Scope.Valid() || !f.Claim.valid() || !f.Config.valid() ||
		!id(f.Audience) || !id(f.InstanceProof) {
		return false
	}
	return f.TargetKind == ModelGateway || f.TargetKind == MCPGateway
}

// NewAttemptInvocationGate 只接受权威读端与已校验围栏；未接线即失败关闭。
func NewAttemptInvocationGate(
	authority InvocationGateAuthority, fence InvocationGateFence,
) (*AttemptInvocationGate, error) {
	// 权威读端缺失属于必需授权依赖未接线，按 503002 失败关闭。
	if authority == nil {
		return nil, gateUnavailable(ErrUnavailable)
	}
	// 围栏不合法或原领取已过期，不得先构造门禁再等权威补证。
	if !validGateFence(fence) || !fence.Claim.Expires.After(time.Now()) {
		return nil, gateDenied(ErrInvalid)
	}
	// 只登记权威读端与围栏，令牌与委托由后续链路逐项附加。
	return &AttemptInvocationGate{authority: authority, fence: fence}, nil
}

// 撤销后不再需要等待门禁轮询，也不以旧凭据继续回应业务出站。
// close 撤销内存中的网关凭据并封闭出站，不依赖轮询或历史回执。
func (g *AttemptInvocationGate) close() {
	if g == nil {
		return
	}
	g.closed = true
	g.credential = GatewayCredential{}
}

// OutboundClosed 供执行控制确认失败关闭后的出站状态，不暴露凭据内容。
// 空门禁视作未接线，同样返回已封闭，避免误判为可继续出站。
func (g *AttemptInvocationGate) OutboundClosed() bool { return g == nil || g.closed }

// Close 由可信停止路径撤销本次访问密钥与网关凭据。
// 该操作不产生权威回执，也不改变任务中心的门禁登记状态。
func (g *AttemptInvocationGate) Close() { g.close() }

// 该语义对应 initializeAttemptInvocationGate 的「先装门禁再登记」。
// Register 在 EXCHANGE 之前读取并登记权威 OPEN 事实，不生成本地 OPEN 回执。
// 登记只读取权威当前状态；关闭、未决、超时或错绑一律按依赖不可用收敛。
// 任何补记、重放或本地生成 OPEN 回执都会在这里被拒绝。
func (g *AttemptInvocationGate) Register(ctx context.Context) error {
	// 门禁已封闭或权威未接线时不发起读取，直接失败关闭。
	if g == nil || g.authority == nil || g.closed {
		g.close()
		return gateUnavailable(ErrUnavailable)
	}
	// 上下文取消属于权威事实未确认，不能当作 OPEN 已成立。
	if err := ctx.Err(); err != nil {
		g.close()
		return gateUnavailable(err)
	}
	// 只按原四元组查证，不附带端口、来源地址或任务自报身份。
	receipt, err := g.authority.ReadAttemptInvocationGate(ctx, gateBinding(g.fence))
	if err != nil || receipt.State != attemptGateOpenState || !id(receipt.GateRef) ||
		receipt.Binding != gateBinding(g.fence) {
		g.close()
		return gateUnavailable(err)
	}
	// 只保留当前成立的稳定 gate_ref，历史快照不进入登记表。
	g.receipt = receipt
	return nil
}

// sameGateDelegationFence 核对委托回执、原围栏与环境引用同源，不接受跨执行复用。
// 执行主体固定为 WORKER，环境引用与任务上下文都取自已验证回执。
func sameGateDelegationFence(d *TargetDelegation, f InvocationGateFence) bool {
	b := gateBinding(f)
	claim := taskClaim{b.Task, b.Attempt, b.Claim, b.Epoch}
	return d.fence.taskClaim == claim && d.fence.Config == f.Config &&
		d.receipt.Context == taskContext{"TASK", claim} &&
		d.receipt.Environment == f.Scope.Environment && d.receipt.Subject == "WORKER"
}

// AttachCredential 只接收本次 EXCHANGE 返回的内存凭据，不接受员工令牌或静态开发 token。
// 凭据必须来自本次 ISSUE 的同一委托与本次 EXCHANGE 的内存结果。
// 员工令牌、协调凭据、静态开发 token 与历史回执都不具备可附加形状。
func (g *AttemptInvocationGate) AttachCredential(d *TargetDelegation, c GatewayCredential) error {
	// 未登记 OPEN 或已封闭时，不允许先挂凭据再补门禁。
	if g == nil || g.closed || g.receipt.State != attemptGateOpenState {
		g.close()
		return gateUnavailable(ErrUnavailable)
	}
	// 委托、凭据标识、令牌形状、三项有效期与受众围栏同源核验。
	if d == nil || c.delegation != d || !id(c.id) || !validToken(c.token) ||
		!c.expires.After(time.Now()) || !d.receipt.Expires.After(time.Now()) ||
		!d.claimExpires.After(time.Now()) || d.receipt.Audience != g.fence.Audience ||
		d.receipt.Target.Kind != g.fence.TargetKind || !sameGateDelegationFence(d, g.fence) {
		g.close()
		return gateDenied(ErrInvalid)
	}
	// 只在内存中持有本次委托与网关凭据，不写 journal、日志或工作区文件。
	g.delegation, g.credential = d, c
	return nil
}

// verifyRequest 逐请求复核围栏、有效期与受众身份，任一不符即封闭出站。
// 每次出站都重新判定，绝不因为上一次放行就跳过受众或有效期检查。
// 判定不引入本地缓存续期，也不因委托仍在而延长原领取租约。
func (g *AttemptInvocationGate) verifyRequest(ctx context.Context, req OutboundRequest) error {
	// 缺少登记、委托或已封闭都属于权威事实未确认。
	if g == nil || g.authority == nil || g.closed || g.delegation == nil ||
		g.receipt.State != attemptGateOpenState {
		g.close()
		return gateUnavailable(ErrUnavailable)
	}
	// 取消与超时不改写为成功，原因链保留给排障使用。
	if err := ctx.Err(); err != nil {
		g.close()
		return gateUnavailable(err)
	}
	// 围栏逐字段一致，实例通道绑定不可由端口、源 IP 或单独 Bearer 替代。
	if req.Fence != g.fence || !validGateFence(req.Fence) ||
		req.InstanceProof == "" || req.InstanceProof != g.fence.InstanceProof {
		g.close()
		return gateDenied(ErrInvalid)
	}
	// 有效截止取本次委托、领取 leases 与网关凭据的本地同一时刻判定。
	// 任一过期即按 401002 封闭出站，不以缓存凭据续发。
	now := time.Now()
	if !g.delegation.receipt.Expires.After(now) || !g.delegation.claimExpires.After(now) ||
		!g.fence.Claim.Expires.After(now) || !g.credential.expires.After(now) {
		g.close()
		return gateExpired(ErrInvalid)
	}
	if g.delegation.receipt.Audience != g.fence.Audience ||
		g.delegation.receipt.Target.Kind != g.fence.TargetKind {
		g.close()
		return gateDenied(ErrInvalid)
	}
	return nil
}

// AuthorizeOutbound 在每次业务出站前重新读取权威 OPEN 并复核受众、有效期与围栏。
// 任何一项未确认即封闭出站；不回落静态开发 token，也不以历史回执续发。
func (g *AttemptInvocationGate) AuthorizeOutbound(ctx context.Context, req OutboundRequest) (string, error) {
	// 先做本地围栏与有效期判定，失败时已封闭出站且不带令牌返回。
	if err := g.verifyRequest(ctx, req); err != nil {
		return "", err
	}
	// 逐请求重新读取当前 OPEN，禁止复用登记时的历史回执取得新动作权限。
	// gate_ref 变化、门禁关闭或权威不可用都不构成新动作权限。
	current, err := g.authority.ReadAttemptInvocationGate(ctx, gateBinding(g.fence))
	if err != nil || current != g.receipt || current.State != attemptGateOpenState {
		g.close()
		return "", gateUnavailable(err)
	}
	// 最后一层逐请求围栏仍由凭据自身的委托关系承担，不裸取 Bearer。
	token, err := g.credential.BearerForRequest(req)
	if err != nil {
		g.close()
		return "", specconst.Wrap(specconst.CodeForbidden, err)
	}
	return token, nil
}

// invocationGateRequest 从已校验的权威读回构造出站围栏，实例绑定取本次调用关联键。
// 不读取端口、源 IP 或请求头自报身份；proof 由宿主受管通道给出。
// 该请求只用于进程内门禁判定，不是新增的 HTTP 报文字段。
func invocationGateRequest(e Execution, d *TargetDelegation, proof string) OutboundRequest {
	// 受众与目标类型沿用同一委托回执，避免调用方另行指定受众。
	fence := InvocationGateFence{Scope: e.Scope, Claim: e.Binding.Claim, Config: e.Config.Ref,
		Audience: d.receipt.Audience, TargetKind: d.receipt.Target.Kind, InstanceProof: proof}
	return OutboundRequest{Fence: fence, InstanceProof: proof}
}

// InitializeAttemptInvocationGate 按 ISSUE→OPEN→EXCHANGE 顺序建立本次尝试的门禁。
// authority 未接线或 OPEN 未确认时不进入 EXCHANGE，返回 503002 并封闭出站。
func InitializeAttemptInvocationGate(
	ctx context.Context, issuer ModelCredentialIssuer, authority InvocationGateAuthority,
	e Execution, kind string, resources []string, proof string,
) (*AttemptInvocationGate, error) {
	// ISSUE 与 OPEN 的窄端口任一未接线即失败关闭，不做本地替代装配。
	if issuer == nil || authority == nil {
		return nil, gateUnavailable(ErrUnavailable)
	}
	// 原键按固定键域派生，重试不换键；ISSUE 只确认签发资格。
	issueKey, err := commandKey(commandDomain(e.Scope, "DELEGATION_ISSUE", "claim:"+e.Binding.ID))
	if err != nil {
		return nil, specconst.Wrap(specconst.CodeAuthorizationDown, err)
	}
	// ISSUE 只得到原委托引用，不含令牌，也不代表执行或发送许可。
	d, err := issuer.Issue(ctx, issueKey, e, kind, resources)
	if err != nil || d == nil {
		return nil, gateUnavailable(err)
	}
	// 围栏受众与目标类型取自已核验的委托回执，不由调用方任意指定。
	// 实例通道绑定来自宿主受管通道，不取端口、源 IP 或请求头自报值。
	fence := InvocationGateFence{Scope: e.Scope, Claim: e.Binding.Claim, Config: e.Config.Ref,
		Audience: d.receipt.Audience, TargetKind: d.receipt.Target.Kind, InstanceProof: proof}
	g, err := NewAttemptInvocationGate(authority, fence)
	if err != nil {
		return nil, err
	}
	// OPEN 必须先在权威确认，未确认或历史回执都不进入 EXCHANGE。
	if err := g.Register(ctx); err != nil {
		return nil, err
	}
	// EXCHANGE 使用独立的原键，且只在 OPEN 已登记后发起。
	exchangeKey, err := commandKey(commandDomain(e.Scope, "GATEWAY_EXCHANGE", "delegation:"+d.receipt.Ref))
	if err != nil {
		g.close()
		return nil, specconst.Wrap(specconst.CodeAuthorizationDown, err)
	}
	// 兑换失败即封闭出站，不保留半条可复用的委托链。
	c, err := issuer.Exchange(ctx, exchangeKey, d)
	if err != nil {
		g.close()
		return nil, gateUnavailable(err)
	}
	// 附加凭据仍要复核委托、受众与围栏，不能把兑换成功当作放行。
	if err := g.AttachCredential(d, c); err != nil {
		return nil, err
	}
	return g, nil
}
