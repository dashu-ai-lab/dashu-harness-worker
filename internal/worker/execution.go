package worker

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// ExecutionReader 查询 Governance 当前记录的事实。
// 两个响应均不是模型或 MCP 凭据，也不能证明实际调用已获准发送。
type ExecutionReader interface {
	ReadBinding(context.Context, Claim) (ExecutionBinding, error)
	ReadConfig(context.Context, Claim, Ref) (ExecutionConfig, error)
}

type ExecutionBinding struct {
	Claim
	Mode        string  `json:"execution_mode"`
	Worker      string  `json:"worker_ref"`
	Config      Ref     `json:"effective_runtime_config_ref"`
	Tenant      string  `json:"tenant_ref"`
	Employee    string  `json:"employee_id"`
	Project     *string `json:"project_ref"`
	Environment string  `json:"environment_ref"`
	Lane        string  `json:"lane_key"`
}

type BindingFence struct {
	Resource   Ref    `json:"resource_ref"`
	Binding    string `json:"binding_id"`
	Generation int64  `json:"generation"`
}

type ExecutionConfig struct {
	Ref               Ref            `json:"effective_runtime_config_ref"`
	Base              Ref            `json:"base_runtime_config_ref"`
	Model             Ref            `json:"model_resource_ref"`
	LogicalModel      string         `json:"logical_model_id"`
	Resources         []Selection    `json:"runtime_resources"`
	Dependencies      []Ref          `json:"dependency_refs"`
	Fences            []BindingFence `json:"binding_fences"`
	Engine            string         `json:"engine"`
	Mode              string         `json:"execution_mode"`
	Project           *string        `json:"project_ref"`
	Environment       string         `json:"environment_ref"`
	Lane              string         `json:"lane_key"`
	BindingGeneration string         `json:"binding_generation_ref"`
	HarnessPlan       *HarnessPlan   `json:"harness_plan,omitempty"`
	PreviewExpires    time.Time      `json:"preview_expires_at"`
}

// 字段顺序与 Governance v2 摘要的字段投影一致。
type HarnessPlan struct {
	SchemaVersion      int            `json:"schema_version"`
	RuntimeProfile     Ref            `json:"runtime_profile_ref"`
	PlatformPrompt     Ref            `json:"platform_prompt_ref"`
	EnterpriseTemplate *Ref           `json:"enterprise_template_ref"`
	TemplateVars       map[string]any `json:"template_vars"`
	BuiltinTools       []string       `json:"builtin_tool_keys"`
	ArtifactFences     []BindingFence `json:"artifact_fences"`
}

func (h *HarnessPlan) valid(needed map[string]Ref) bool {
	if h.SchemaVersion != 1 || h.TemplateVars == nil || len(h.TemplateVars) > 16 ||
		h.BuiltinTools == nil || len(h.BuiltinTools) != 0 {
		return false
	}
	refs := []Ref{h.RuntimeProfile, h.PlatformPrompt}
	if h.EnterpriseTemplate != nil {
		refs = append(refs, *h.EnterpriseTemplate)
	} else if len(h.TemplateVars) != 0 {
		return false
	}
	if len(h.ArtifactFences) != len(refs) {
		return false
	}
	seen := map[string]bool{}
	for i, r := range refs {
		f := h.ArtifactFences[i]
		if !r.valid() || seen[r.ID] || f.Resource != r || !id(f.Binding) || f.Generation < 1 || f.Generation > maxEpoch {
			return false
		}
		if _, exists := needed[r.ID]; exists {
			return false
		}
		seen[r.ID] = true
	}
	for key, value := range h.TemplateVars {
		if !id(key) {
			return false
		}
		switch v := value.(type) {
		case string:
			if !id(v) {
				return false
			}
		case bool:
		case float64:
			if !(v >= -1000000000 && v <= 1000000000 && float64(int64(v)) == v && (v != 0 || 1/v > 0)) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (c ExecutionConfig) digestMatches(scope Scope, binding ExecutionBinding) bool {
	if (c.Ref.Version == "v2") != (c.HarnessPlan != nil) {
		return false
	}
	if c.HarnessPlan == nil {
		return true // 旧版快照仍绑定服务端引用和租约
	}
	expected := c.Ref.Digest
	c.Ref.Digest = ""
	raw, err := json.Marshal(struct {
		Domain  string
		Scope   [4]string
		Profile ExecutionConfig
	}{"harness-plan-config-v2", [4]string{scope.Tenant, scope.Environment, binding.Employee, scope.Lane}, c})
	if err != nil {
		return false
	}
	sum := sha256.Sum256(raw)
	return expected == "sha256:"+hex.EncodeToString(sum[:])
}

// HarnessPlanRuntime 匹配已安装运行时的能力，而非任务声明。
type HarnessPlanRuntime interface {
	SupportsHarnessPlan(profile Ref, version int) bool
}

func supportsHarnessPlan(runtime Runtime, plan *HarnessPlan) bool {
	r, ok := runtime.(HarnessPlanRuntime)
	return ok && r.SupportsHarnessPlan(plan.RuntimeProfile, plan.SchemaVersion)
}

// Execution 包含本次启动所需的回读数据，不写入持久化日志。
// 运行时仍需按目标获取凭据，并通过各网关的准入检查。
type Execution struct {
	Scope   Scope
	Job     Pull
	Binding ExecutionBinding
	Config  ExecutionConfig
	// Invocation 是 Runner 已落盘的单模型调用键，Harness 多调用路径不得复用。
	Invocation string
}

func sameProject(value *string, expected string) bool {
	if expected == "" {
		return value == nil
	}
	return value != nil && *value == expected
}

func (b ExecutionBinding) matches(scope Scope, job Pull, live Claim) bool {
	return b.Claim.valid() && b.Claim.same(live) && !b.Expires.Before(live.Expires) && b.Mode == "BACKGROUND" && b.Worker == scope.Worker && b.Tenant == scope.Tenant && b.Environment == scope.Environment && b.Lane == scope.Lane && id(b.Employee) && b.Config == *job.Config && sameProject(b.Project, job.Input.Project)
}

func (c ExecutionConfig) matches(scope Scope, job Pull) bool {
	if c.Ref != *job.Config || c.Base != job.Input.Base || !c.Model.valid() || !id(c.LogicalModel) || c.Engine != "HARNESS" || c.Mode != "BACKGROUND" || !sameProject(c.Project, job.Input.Project) || c.Environment != scope.Environment || c.Lane != scope.Lane || !id(c.BindingGeneration) || c.PreviewExpires.IsZero() || c.Resources == nil || c.Dependencies == nil || len(c.Dependencies) > 100 || len(c.Fences) > 201 || len(c.Resources) != len(job.Input.Resources) {
		return false
	}
	// 忽略顺序，精确比较所选资源和工具集合。
	// 依赖项可能需要围栏约束，但不能向已选集合追加 MCP 工具。
	expected := make(map[string]Selection, len(job.Input.Resources))
	needed := map[string]Ref{c.Model.ID: c.Model}
	add := func(r Ref) bool {
		if old, ok := needed[r.ID]; !r.valid() || (ok && old != r) {
			return false
		}
		needed[r.ID] = r
		return true
	}
	for _, selection := range job.Input.Resources {
		expected[selection.Ref.ID] = selection
	}
	for _, selection := range c.Resources {
		v, ok := expected[selection.Ref.ID]
		if !ok || selection.Ref != v.Ref || selection.Kind != v.Kind || selection.Tools == nil || !sameTools(selection.Tools, v.Tools) || !add(selection.Ref) {
			return false
		}
		delete(expected, selection.Ref.ID)
	}
	for _, dep := range c.Dependencies {
		if !add(dep) {
			return false
		}
	}
	if h := c.HarnessPlan; h != nil {
		if !h.valid(needed) {
			return false
		}
		for _, x := range c.Resources {
			if x.Kind == "PLUGIN" {
				return false
			}
		}
	}
	for _, f := range c.Fences {
		ref, ok := needed[f.Resource.ID]
		if !ok || ref != f.Resource || !id(f.Binding) || f.Generation < 1 || f.Generation > maxEpoch {
			return false
		}
		delete(needed, f.Resource.ID)
	}
	return len(needed) == 0
}

func sameTools(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

type ExecutionClient struct {
	binding          *Client // 使用 taskRecovery 受众值
	config           *Client // 使用 runtimeRead 受众值，仅限 EXECUTE 阶段
	issuer           ExecutionReadCredentialSource
	readerThumbprint string
}

// ExecutionReadCredentialRequest 描述每次读取要绑定的受众、原领取与实际读端证书。
// 指纹来自 TLS 客户端配置，不接受任务数据或环境内的指纹声明。
type ExecutionReadCredentialRequest struct {
	Audience                    string
	Claim                       Claim
	ReaderCertificateThumbprint string
}

// ExecutionReadCredentialSource 必须为每次读取提供实时、短效凭据，不能复用协调令牌。
// 此接口是 Worker 本地注入点，并非 Identity HTTP 签发契约。
type ExecutionReadCredentialSource interface {
	ExecutionReadBearer(context.Context, ExecutionReadCredentialRequest) (string, error)
}

type readBearer string

func (b readBearer) Bearer(context.Context) (string, error) { return string(b), nil }

// NewScopedExecutionClient 只接收读端 mTLS 和短期凭据源，不允许配置静态令牌兜底。
func NewScopedExecutionClient(origin string, ca []byte, cert tls.Certificate,
	issuer ExecutionReadCredentialSource,
) (*ExecutionClient, error) {
	if issuer == nil || len(cert.Certificate) == 0 {
		return nil, ErrInvalid
	}
	cert.Certificate = slices.Clone(cert.Certificate)
	for i, raw := range cert.Certificate {
		cert.Certificate[i] = slices.Clone(raw)
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil, ErrInvalid
	}
	cert.Leaf = leaf
	transport, err := newClient(origin, ca, cert, nil)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(leaf.Raw)
	return &ExecutionClient{binding: transport, config: transport, issuer: issuer,
		readerThumbprint: base64.RawURLEncoding.EncodeToString(digest[:])}, nil
}

func (c *ExecutionClient) read(ctx context.Context, transport *Client, audience string, claim Claim, path string, out any) error {
	if c.issuer == nil {
		return transport.call(ctx, "GET", path, "", nil, out)
	}
	ctx, cancel := context.WithDeadline(ctx, claim.Expires)
	defer cancel()
	if ctx.Err() != nil {
		return ErrUnavailable
	}
	token, err := c.issuer.ExecutionReadBearer(ctx, ExecutionReadCredentialRequest{
		Audience: audience, Claim: claim, ReaderCertificateThumbprint: c.readerThumbprint,
	})
	if err != nil || !validToken(token) || ctx.Err() != nil {
		return ErrUnavailable
	}
	request := *transport // Per request; do not mutate the shared transport or credentials.
	request.creds = readBearer(token)
	return request.call(ctx, "GET", path, "", nil, out)
}

// 两种受众分别使用显式注入的客户端。读取被拒绝后，
// 不使用另一受众的凭据或轮询客户端重试。
func NewExecutionClient(binding, config *Client) (*ExecutionClient, error) {
	if binding == nil || config == nil || binding == config || binding.origin != config.origin {
		return nil, ErrInvalid
	}
	return &ExecutionClient{binding: binding, config: config}, nil
}

func pathID(idValue string) bool { return id(idValue) && idValue != "." && idValue != ".." }

func (c *ExecutionClient) ReadBinding(ctx context.Context, claim Claim) (ExecutionBinding, error) {
	var v ExecutionBinding
	if !claim.valid() || !pathID(claim.Task) || !pathID(claim.Attempt) {
		return v, ErrInvalid
	}
	q := url.Values{"claim_id": {claim.ID}, "epoch": {strconv.FormatInt(claim.Epoch, 10)}}
	p := "/internal/v1/tasks/" + claim.Task + "/attempts/" + claim.Attempt + "/execution-binding?" + q.Encode()
	err := c.read(ctx, c.binding, "taskRecovery", claim, p, &v)
	return v, err
}

func (c *ExecutionClient) ReadConfig(ctx context.Context, claim Claim, ref Ref) (ExecutionConfig, error) {
	var v ExecutionConfig
	if !claim.valid() || !ref.valid() || !pathID(ref.ID) || !pathID(ref.Version) {
		return v, ErrInvalid
	}
	q := url.Values{
		"digest": {ref.Digest}, "phase": {"EXECUTE"}, "task_id": {claim.Task},
		"attempt_id": {claim.Attempt}, "claim_id": {claim.ID}, "epoch": {strconv.FormatInt(claim.Epoch, 10)},
	}
	p := "/internal/v1/runtime-configs/" + ref.ID + "/versions/" + ref.Version + "?" + q.Encode()
	err := c.read(ctx, c.config, "runtimeRead", claim, p, &v)
	return v, err
}

type ModelCredentialIssuer interface {
	Issue(context.Context, string, Execution, string, []string) (*TargetDelegation, error)
	Exchange(context.Context, string, *TargetDelegation) (GatewayCredential, error)
}

// ModelCallFence 将响应及其产物绑定到本次调用，
// 而不是仅关联模型名或更早执行代次的任务。
type ModelCallFence struct {
	Scope                            Scope
	Task, Attempt, Claim, Invocation string
	Epoch                            int64
	Config, Model                    Ref
	LogicalModel                     string
}

type ModelCallResult struct {
	Fence ModelCallFence
	Text  string
}

// GovernedModelGateway 必须先完成实时准入检查和计量，再向供应方发送请求。
// 派发结果不确定时，不得换键重试。
type GovernedModelGateway interface {
	Check(context.Context) error
	Invoke(context.Context, ModelCallFence, string, GatewayCredential) (ModelCallResult, error)
}

// ModelArtifactStore 必须在本次调用的围栏约束下提交并校验不可变产物。
// 写入重放时必须保留原有引用。
type ModelArtifactStore interface {
	Check(context.Context) error
	CommitModelResult(context.Context, ModelCallResult) (Ref, error)
}

// SingleModelRuntime 仅处理纯文本指令。
// 只能部署到准入策略排除带素材或工具任务的执行通道。
type SingleModelRuntime struct {
	identity  ModelCredentialIssuer
	gateway   GovernedModelGateway
	artifacts ModelArtifactStore
	// gate 由组合根注入已登记的 OPEN 门禁；未注入不改变既有装配路径。
	gate *AttemptInvocationGate
}

// SetAttemptInvocationGate 只在取得可信 OPEN 登记后注入，不接受本地伪造门禁。
func (r *SingleModelRuntime) SetAttemptInvocationGate(g *AttemptInvocationGate) {
	if r != nil {
		r.gate = g
	}
}

func NewSingleModelRuntime(
	identity ModelCredentialIssuer, gateway GovernedModelGateway, artifacts ModelArtifactStore,
) (*SingleModelRuntime, error) {
	if identity == nil || gateway == nil || artifacts == nil {
		return nil, ErrInvalid
	}
	return &SingleModelRuntime{identity: identity, gateway: gateway, artifacts: artifacts}, nil
}

func (r *SingleModelRuntime) ready() bool {
	return r != nil && r.identity != nil && r.gateway != nil && r.artifacts != nil
}

func (r *SingleModelRuntime) Check(ctx context.Context) error {
	if !r.ready() {
		return ErrUnavailable
	}
	if ctx.Err() != nil || r.gateway.Check(ctx) != nil || ctx.Err() != nil ||
		r.artifacts.Check(ctx) != nil || ctx.Err() != nil {
		return ErrUnavailable
	}
	return nil
}

func (r *SingleModelRuntime) credential(ctx context.Context, e Execution) (GatewayCredential, error) {
	issueKey, err := commandKey(commandDomain(e.Scope, "DELEGATION_ISSUE", "claim:"+e.Binding.ID))
	if err != nil {
		return GatewayCredential{}, ErrUnavailable
	}
	d, err := r.identity.Issue(ctx, issueKey, e, ModelGateway, nil)
	if err != nil || d == nil || ctx.Err() != nil {
		return GatewayCredential{}, ErrUnavailable
	}
	exchangeKey, err := commandKey(commandDomain(e.Scope, "GATEWAY_EXCHANGE", "delegation:"+d.receipt.Ref))
	if err != nil {
		return GatewayCredential{}, ErrUnavailable
	}
	c, err := r.identity.Exchange(ctx, exchangeKey, d)
	if err != nil || c.delegation != d || !validToken(c.token) || !id(c.id) || !c.expires.After(time.Now()) {
		return GatewayCredential{}, ErrUnavailable
	}
	// 已登记 OPEN 门禁时，出站前按本次围栏逐请求核验；未确认即封闭出站。
	if r.gate != nil {
		if _, err := r.gate.AuthorizeOutbound(ctx, invocationGateRequest(e, d, e.Invocation)); err != nil {
			return GatewayCredential{}, err
		}
	}
	return c, nil
}

func (r *SingleModelRuntime) Run(ctx context.Context, e Execution) (Result, error) {
	if !r.ready() {
		return Result{}, ErrUnavailable
	}
	// 与单模型后台领取策略一致，基础配置继承的依赖同样不能静默忽略。
	// 拒绝发生在签发委托之前，因此不会产生网关调用或成果。
	if _, err := targetFor(e, ModelGateway, nil); err != nil ||
		e.Config.HarnessPlan != nil || e.Config.Ref.Version == "v2" ||
		len(e.Job.Input.Materials) != 0 || len(e.Job.Input.Resources) != 0 ||
		len(e.Config.Dependencies) != 0 || len(e.Config.Fences) != 1 || !keyPattern.MatchString(e.Invocation) {
		return Result{}, ErrInvalid
	}
	ctx, cancel := context.WithDeadline(ctx, e.Binding.Expires)
	defer cancel()
	if ctx.Err() != nil {
		return Result{}, ErrUnavailable
	}
	c, err := r.credential(ctx, e)
	if err != nil || ctx.Err() != nil {
		return Result{}, ErrUnavailable
	}
	// 使用 Runner 已持久化的调用标识，将产物提交与网关响应关联。
	// 派发结果不确定时，不生成新调用键。
	f := ModelCallFence{
		Scope: e.Scope, Task: e.Binding.Task, Attempt: e.Binding.Attempt, Claim: e.Binding.ID,
		Invocation: e.Invocation, Epoch: e.Binding.Epoch, Config: e.Config.Ref,
		Model: e.Config.Model, LogicalModel: e.Config.LogicalModel,
	}
	response, err := r.gateway.Invoke(ctx, f, e.Job.Input.Instruction, c)
	if err != nil || ctx.Err() != nil {
		return Result{}, ErrUnavailable
	}
	const maxModelResultBytes = 1 << 20
	if response.Fence != f || len(response.Text) > maxModelResultBytes ||
		!utf8.ValidString(response.Text) || strings.TrimSpace(response.Text) == "" {
		return Result{}, ErrInvalid
	}
	artifact, err := r.artifacts.CommitModelResult(ctx, response)
	if err != nil || !artifact.valid() || ctx.Err() != nil {
		return Result{}, ErrUnavailable
	}
	return Result{Epoch: f.Epoch, Outcome: "SUCCEEDED", Artifacts: []Ref{artifact}}, nil
}

var _ Runtime = (*SingleModelRuntime)(nil)
