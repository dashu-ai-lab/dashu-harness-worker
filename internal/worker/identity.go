package worker

import (
	"context"
	"encoding/json"
	"slices"
	"time"
)

const (
	ModelGateway = "MODEL_GATEWAY"
	MCPGateway   = "MCP_GATEWAY"
)

type runtimeTarget struct {
	Kind      string   `json:"kind"`
	Config    Ref      `json:"runtime_config_ref"`
	Resources []string `json:"resource_ids,omitempty"`
}

func (t *runtimeTarget) UnmarshalJSON(raw []byte) error {
	type fields runtimeTarget
	var v fields
	var obj map[string]json.RawMessage
	if strict(raw, &v) != nil || json.Unmarshal(raw, &obj) != nil {
		return ErrInvalid
	}
	_, present := obj["resource_ids"]
	if (v.Kind == ModelGateway && present) || (v.Kind == MCPGateway && len(v.Resources) == 0) || (v.Kind != ModelGateway && v.Kind != MCPGateway) {
		return ErrInvalid
	}
	*t = runtimeTarget(v)
	return nil
}

func (t runtimeTarget) matches(v runtimeTarget) bool {
	return t.Kind == v.Kind && t.Config == v.Config && (t.Resources == nil) == (v.Resources == nil) && sameTools(t.Resources, v.Resources)
}

func targetFor(e Execution, kind string, resources []string) (runtimeTarget, error) {
	if !e.Scope.Valid() || !e.Job.valid() || e.Job.Claim == nil || !e.Binding.matches(e.Scope, e.Job, *e.Job.Claim) || !e.Config.matches(e.Scope, e.Job) {
		return runtimeTarget{}, ErrInvalid
	}
	t := runtimeTarget{Kind: kind, Config: e.Config.Ref}
	if kind == ModelGateway && len(resources) == 0 {
		return t, nil
	}
	if kind != MCPGateway || len(resources) == 0 || len(resources) > 100 {
		return runtimeTarget{}, ErrInvalid
	}
	selected := map[string]bool{}
	for _, s := range e.Config.Resources {
		if s.Kind == "MCP" {
			selected[s.Ref.ID] = true
		}
	}
	for _, r := range resources {
		if !selected[r] {
			return runtimeTarget{}, ErrInvalid
		}
		delete(selected, r)
	}
	t.Resources = slices.Clone(resources)
	slices.Sort(t.Resources)
	return t, nil
}

type taskClaim struct {
	Task    string `json:"task_id"`
	Attempt string `json:"attempt_id"`
	Claim   string `json:"claim_id"`
	Epoch   int64  `json:"epoch"`
}
type taskContext struct {
	Kind string `json:"kind"`
	taskClaim
}
type identityFence struct {
	taskClaim
	Config Ref `json:"effective_runtime_config_ref"`
}
type delegationReceipt struct {
	Ref         string        `json:"delegation_ref"`
	Subject     string        `json:"execution_subject"`
	Audience    string        `json:"audience"`
	Environment string        `json:"environment_ref"`
	Context     taskContext   `json:"context"`
	Target      runtimeTarget `json:"target"`
	Models      []Ref         `json:"model_refs"`
	Expires     time.Time     `json:"expires_at"`
	Policy      string        `json:"policy_revision"`
}

// TargetDelegation 只能由本客户端验证通过的响应构造。
// 尤其不能直接兑换 Governance 的引导引用。
type TargetDelegation struct {
	owner        *IdentityClient
	receipt      delegationReceipt
	fence        identityFence
	claimExpires time.Time
}

type credentialReceipt struct {
	ID       string        `json:"credential_id"`
	Token    string        `json:"access_token"`
	Type     string        `json:"token_type"`
	Audience string        `json:"audience"`
	Target   runtimeTarget `json:"target"`
	Expires  time.Time     `json:"expires_at"`
	Fence    identityFence `json:"binding"`
}

// GatewayCredential 是仅保存在内存中的权限凭据。格式化输出时会隐藏敏感值，
// 且其字段不会参与 JSON 序列化。
type GatewayCredential struct {
	delegation *TargetDelegation
	id         string
	token      string
	expires    time.Time
}

func (GatewayCredential) String() string     { return "[gateway credential redacted]" }
func (v GatewayCredential) GoString() string { return v.String() }

// Bearer 仅在网关受众完全匹配且本地有效期未过时返回令牌。
// 网关仍须校验当前权限和准入状态。
func (v GatewayCredential) Bearer(audience string) (string, error) {
	if v.delegation == nil || v.delegation.receipt.Audience != audience || !v.expires.After(time.Now()) {
		return "", ErrInvalid
	}
	return v.token, nil
}

// BearerForRequest 是逐请求围栏校验的接入点：先核对本次委托、受众、锁版配置
// 与实例通道绑定同源，再复用 Bearer 的有效期判定；不以端口、源 IP 或单独 Bearer 作身份。
func (v GatewayCredential) BearerForRequest(req OutboundRequest) (string, error) {
	claim := taskClaim{req.Fence.Claim.Task, req.Fence.Claim.Attempt,
		req.Fence.Claim.ID, req.Fence.Claim.Epoch}
	if v.delegation == nil || !validGateFence(req.Fence) || req.InstanceProof == "" ||
		req.InstanceProof != req.Fence.InstanceProof ||
		v.delegation.receipt.Audience != req.Fence.Audience ||
		v.delegation.receipt.Target.Kind != req.Fence.TargetKind ||
		v.delegation.receipt.Environment != req.Fence.Scope.Environment ||
		v.delegation.fence.taskClaim != claim || v.delegation.fence.Config != req.Fence.Config {
		return "", ErrInvalid
	}
	return v.Bearer(req.Fence.Audience)
}

type IdentityClient struct {
	issuer, exchange           *Client
	modelAudience, mcpAudience string
	maxTTL                     time.Duration
}

func NewIdentityClient(issuer, exchange *Client, modelAudience, mcpAudience string, maxTTL time.Duration) (*IdentityClient, error) {
	if issuer == nil || exchange == nil || issuer == exchange || issuer.origin != exchange.origin || !id(modelAudience) || !id(mcpAudience) || modelAudience == mcpAudience || maxTTL <= 0 || maxTTL > 5*time.Minute {
		return nil, ErrInvalid
	}
	return &IdentityClient{issuer, exchange, modelAudience, mcpAudience, maxTTL}, nil
}

// Issue 不会主动触发执行。调用方提供并保留原始命令键用于重试，
// 本客户端不生成替代键。
func (c *IdentityClient) Issue(ctx context.Context, key string, e Execution, kind string, resourceIDs []string) (*TargetDelegation, error) {
	target, err := targetFor(e, kind, resourceIDs)
	if err != nil {
		return nil, err
	}
	if !e.Binding.Expires.After(time.Now()) || !keyPattern.MatchString(key) {
		return nil, ErrInvalid
	}
	b := e.Binding
	fence := identityFence{taskClaim{b.Task, b.Attempt, b.ID, b.Epoch}, target.Config}
	scope := taskContext{"TASK", fence.taskClaim}
	req := struct {
		Subject string        `json:"execution_subject"`
		Context taskContext   `json:"context"`
		Target  runtimeTarget `json:"target"`
	}{"WORKER", scope, target}
	deadline, stop := context.WithDeadline(ctx, b.Expires)
	defer stop()
	var receipt delegationReceipt
	if err := c.issuer.call(deadline, "POST", "/internal/v1/identity/runtime-delegations", key, req, &receipt); err != nil {
		return nil, err
	}
	audience := c.modelAudience
	modelOK := len(receipt.Models) == 1 && receipt.Models[0] == e.Config.Model
	if kind == MCPGateway {
		audience = c.mcpAudience
		modelOK = receipt.Models != nil && len(receipt.Models) == 0
	}
	if !id(receipt.Ref) || receipt.Ref == b.Delegation || receipt.Subject != "WORKER" || receipt.Context != scope || receipt.Audience != audience || receipt.Environment != e.Scope.Environment || !receipt.Target.matches(target) || !modelOK || !id(receipt.Policy) || !receipt.Expires.After(time.Now()) || receipt.Expires.After(b.Expires) {
		return nil, ErrInvalid
	}
	return &TargetDelegation{c, receipt, fence, b.Expires}, nil
}

func (c *IdentityClient) Exchange(ctx context.Context, key string, d *TargetDelegation) (GatewayCredential, error) {
	return c.redeem(ctx, key, d, nil)
}

// Renew 不得延长原有回读或委托授权的有效边界，
// 也不会为 Governance 租约续期。
func (c *IdentityClient) Renew(ctx context.Context, key string, d *TargetDelegation, prior GatewayCredential) (GatewayCredential, error) {
	if d == nil || prior.delegation != d || !id(prior.id) || !prior.expires.After(time.Now()) {
		return GatewayCredential{}, ErrInvalid
	}
	return c.redeem(ctx, key, d, &prior.id)
}

func (c *IdentityClient) redeem(ctx context.Context, key string, d *TargetDelegation, prior *string) (GatewayCredential, error) {
	now := time.Now()
	if d == nil || d.owner != c || !keyPattern.MatchString(key) || !d.claimExpires.After(now) || !d.receipt.Expires.After(now) {
		return GatewayCredential{}, ErrInvalid
	}
	req := struct {
		Fence      identityFence `json:"binding"`
		Delegation string        `json:"delegation_ref"`
		Mode       string        `json:"mode"`
		Prior      *string       `json:"prior_credential_id"`
	}{d.fence, d.receipt.Ref, "EXCHANGE", prior}
	if prior != nil {
		req.Mode = "RENEW"
	}
	deadline, stop := context.WithDeadline(ctx, d.receipt.Expires)
	defer stop()
	var v credentialReceipt
	if err := c.exchange.call(deadline, "POST", "/internal/v1/identity/gateway-token-exchanges", key, req, &v); err != nil {
		return GatewayCredential{}, err
	}
	now = time.Now()
	if !id(v.ID) || (prior != nil && v.ID == *prior) || len(v.Token) > 16384 || !bearerPattern.MatchString(v.Token) || v.Type != "Bearer" || v.Audience != d.receipt.Audience || !v.Target.matches(d.receipt.Target) || v.Fence != d.fence || !v.Expires.After(now) || v.Expires.After(now.Add(c.maxTTL)) || v.Expires.After(d.receipt.Expires) || v.Expires.After(d.claimExpires) {
		return GatewayCredential{}, ErrInvalid
	}
	return GatewayCredential{d, v.ID, v.Token, v.Expires}, nil
}
