package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

var bridgeKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)
var bridgeHandlePattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

func bridgeKey(v string) bool {
	return v != "." && v != ".." && bridgeKeyPattern.MatchString(v)
}

func bridgeBoundedText(v string, max int) bool {
	return utf8.ValidString(v) && len(strings.TrimSpace(v)) > 0 && len(v) <= max
}

// 唯一目标契约档与冻结版本：不接受旧兼容形状、PILOT 回落或浮动标签。
const (
	TargetContractProfile = "P0_BG_TARGET_V1"
	FrozenSchemaVersion   = 1
	FrozenConfigVersion   = "v2"
	FrozenSDKVersion      = "0.3.0-rc.4"
)

// 本机桥接帧与事件约束，与 bridge.mjs 对齐。
const (
	bridgeProtocolVersion = FrozenSchemaVersion
	bridgeMaxFrame        = 256 * 1024
	bridgeMaxSummary      = 512
	bridgeIOWindow        = 3 * time.Second
	// 停止与回收由可信运行时完成；这里只是本机开发线的有界回收等待，不是契约时间档。
	bridgeReclaimWindow = 500 * time.Millisecond
	// 正常执行只受调用者上下文约束，此窗口仅用于测试证明不会截断正常执行。
	bridgeStopWindow = 10 * time.Second
)

var bridgeRequiredCapabilities = [...]string{
	"instruction_layers", "defaults_disabled", "governed_tools", "confirmed_stop",
}

// BridgeProfile 只由部署装配提供，不得从任务数据或 SDK 包存在性推断。
type BridgeProfile struct {
	ContractProfile   string   `json:"contract_profile"`
	RuntimeProfileRef Ref      `json:"runtime_profile_ref"`
	ProtocolVersion   int      `json:"protocol_version"`
	SDKVersion        string   `json:"sdk_version"`
	RuntimeVersion    string   `json:"runtime_version"`
	Capabilities      []string `json:"capabilities"`
}

// Valid 供部署装配核验受管 profile 结构。
func (p BridgeProfile) Valid() bool { return p.valid() }

func (p BridgeProfile) valid() bool {
	if p.ContractProfile != TargetContractProfile || !p.RuntimeProfileRef.valid() ||
		p.ProtocolVersion != FrozenSchemaVersion ||
		!bridgeKey(p.SDKVersion) || !bridgeKey(p.RuntimeVersion) || len(p.Capabilities) != len(bridgeRequiredCapabilities) {
		return false
	}
	seen := map[string]bool{}
	for _, c := range p.Capabilities {
		if !bridgeKey(c) || seen[c] {
			return false
		}
		seen[c] = true
	}
	for _, required := range bridgeRequiredCapabilities {
		if !seen[required] {
			return false
		}
	}
	return true
}

// RunStartParams 是经受控适配层解析后的启动参数，正文不写入 journal。
type RunStartParams struct {
	SystemInstruction string            `json:"system_instruction"`
	AgentRole         *json.RawMessage  `json:"agent_role"`
	UserInstruction   string            `json:"user_instruction"`
	Materials         []json.RawMessage `json:"materials"`
	Skills            []json.RawMessage `json:"skills"`
	MCPTools          []json.RawMessage `json:"mcp_tools"`
	BuiltinToolKeys   []string          `json:"builtin_tool_keys"`
	WorkspaceHandle   string            `json:"workspace_handle"`
	Provider          string            `json:"provider"`
	Model             string            `json:"model"`
}

func (p RunStartParams) valid() bool {
	if !bridgeBoundedText(p.SystemInstruction, 64*1024) || !bridgeBoundedText(p.UserInstruction, 16*1024) ||
		!bridgeHandlePattern.MatchString(p.WorkspaceHandle) || !bridgeKey(p.Provider) || !bridgeKey(p.Model) ||
		p.BuiltinToolKeys == nil || len(p.BuiltinToolKeys) != 0 {
		return false
	}
	if p.AgentRole != nil && len(*p.AgentRole) > 64*1024 {
		return false
	}
	for _, list := range [][]json.RawMessage{p.Materials, p.Skills, p.MCPTools} {
		if len(list) > 100 {
			return false
		}
		for _, item := range list {
			if len(item) == 0 || len(item) > 16*1024 {
				return false
			}
		}
	}
	return true
}

// 首批驱动只支持 P0；拒绝物料/工具注入、原始用户指令替换或企业角色错绑。
func (p RunStartParams) matches(e Execution) bool {
	if !p.valid() || p.UserInstruction != e.Job.Input.Instruction || p.Model != e.Config.LogicalModel ||
		len(p.Materials) != 0 || len(p.Skills) != 0 || len(p.MCPTools) != 0 {
		return false
	}
	template := e.Config.HarnessPlan.EnterpriseTemplate
	if template == nil {
		return p.AgentRole == nil
	}
	if p.AgentRole == nil {
		return false
	}
	role, err := bridgeObject(*p.AgentRole)
	if err != nil || !bridgeShape(role, "template_ref", "rendered_instruction") {
		return false
	}
	ref, refOK := bridgeRef(role["template_ref"])
	text, textOK := role["rendered_instruction"].(string)
	return refOK && ref == *template && textOK && bridgeBoundedText(text, 64*1024)
}

// PlanMaterializer 按锁定引用读取并渲染受信任指令与受控资源清单。
// 实现由部署方注入；无实现或解析失败时拒绝启动运行时，不拼接提示词模拟分层。
type PlanMaterializer interface {
	Materialize(context.Context, Execution) (RunStartParams, error)
}

// EventEmitter 接收本地进度事件并上报统一 Governance 事件接口。
type EventEmitter interface {
	Emit(context.Context, Event) error
}

// BridgeRuntime 通过固定参数的 Node 入口执行受管 DeepSeek Harness SDK。
type BridgeRuntime struct {
	NodeBin      string
	BridgeScript string
	Profile      BridgeProfile
	Workspace    string
	Env          map[string]string
	Materializer PlanMaterializer
}

func (r *BridgeRuntime) valid() bool {
	return r != nil && filepath.IsAbs(r.NodeBin) && filepath.Clean(r.NodeBin) == r.NodeBin &&
		filepath.IsAbs(r.BridgeScript) && filepath.Clean(r.BridgeScript) == r.BridgeScript &&
		(filepath.IsAbs(r.Workspace) && filepath.Clean(r.Workspace) == r.Workspace || r.Workspace == "") &&
		r.Profile.valid() && r.Materializer != nil
}

// SupportsHarnessPlan 仅接受与受管 profile 匹配的 v1 计划。
func (r *BridgeRuntime) SupportsHarnessPlan(profile Ref, version int) bool {
	return r.valid() && version == 1 && profile == r.Profile.RuntimeProfileRef
}

// Check 只读核验可信部署装配的锁定版本与入口文件，不做逐次握手。
// SDK/Runtime 实际能力由部署预检与每次实例证据核验，不以入口版本自报代替。
func (r *BridgeRuntime) Check(ctx context.Context) error {
	if !r.valid() || ctx.Err() != nil ||
		r.Profile.SDKVersion != FrozenSDKVersion || r.Profile.RuntimeVersion != FrozenSDKVersion {
		return ErrUnavailable
	}
	for _, path := range []string{r.NodeBin, r.BridgeScript} {
		st, err := os.Stat(path)
		if err != nil || !st.Mode().IsRegular() {
			return ErrUnavailable
		}
	}
	return nil
}

// Run 执行单个已授权尝试，并同步受控进度事件（如有注入）。
func (r *BridgeRuntime) Run(ctx context.Context, e Execution) (Result, error) {
	return r.run(ctx, e, nil)
}

// RunWithEvents 在执行期间上报脱敏进度事件；供 Runner 按能力选择。
func (r *BridgeRuntime) RunWithEvents(ctx context.Context, e Execution, emit EventEmitter) (Result, error) {
	return r.run(ctx, e, emit)
}

func (r *BridgeRuntime) run(ctx context.Context, e Execution, emit EventEmitter) (Result, error) {
	// 每次启动再核对锁定装配与冻结版本，不把结构合法当作目标档已锁定。
	if err := r.Check(ctx); err != nil {
		return Result{}, err
	}
	if !r.valid() || e.Config.Ref.Version != FrozenConfigVersion || e.Config.HarnessPlan == nil ||
		!e.Scope.Valid() || !e.Job.valid() || e.Job.Claim == nil ||
		!e.Binding.matches(e.Scope, e.Job, *e.Job.Claim) || !e.Config.matches(e.Scope, e.Job) ||
		!e.Config.digestMatches(e.Scope, e.Binding) {
		return Result{}, ErrInvalid
	}
	plan := e.Config.HarnessPlan
	if !r.SupportsHarnessPlan(plan.RuntimeProfile, plan.SchemaVersion) || len(e.Job.Input.Materials) != 0 ||
		len(e.Config.Resources) != 0 || len(e.Config.Dependencies) != 0 {
		return Result{}, ErrInvalid // P1 物料及工具映射尚未获证，不允许静默忽略授权选择。
	}
	if ctx.Err() != nil || !e.Binding.Expires.After(time.Now()) {
		return Result{}, ErrUnavailable
	}
	params, err := r.Materializer.Materialize(ctx, e)
	if err != nil || ctx.Err() != nil {
		return Result{}, ErrUnavailable
	}
	if !params.matches(e) {
		return Result{}, ErrInvalid
	}
	start := buildStartParams(e, params)
	// 宿主发送前按 P0-BG 输入 Schema 独立校验一次；入口接收后还会再校验一次。
	description, err := json.Marshal(start)
	if err != nil || validateInputDescription(description, true) != nil {
		return Result{}, ErrInvalid
	}
	// 一次性描述随启动写入并由输入关闭界定结束；不确认、不重传、不复起。
	sess, err := r.spawn(ctx, description)
	if err != nil {
		return Result{}, ErrUnavailable
	}
	// 取消、格式/围栏错误与正常结束都由可信运行时 Stop/Reclaim 回收原实例。
	defer sess.close()
	return sess.awaitFrames(ctx, start["run_key"], emit)
}

func (sess *bridgeSession) awaitFrames(ctx context.Context, runKey any, emit EventEmitter) (Result, error) {
	sequence := int64(0)
	ready := false
	for {
		frame, err := sess.receive(ctx)
		if err != nil {
			return Result{}, ErrUnavailable // 取消后不等待入口自报停止。
		}
		switch frame["frame_type"] {
		case "EVENT":
			ev, err := validateBridgeEvent(frame, runKey, &sequence, &ready)
			if err != nil {
				return Result{}, err
			}
			if emit == nil {
				continue
			}
			eventCtx, stopEvent := context.WithTimeout(ctx, bridgeIOWindow)
			err = emit.Emit(eventCtx, ev)
			stopEvent()
			if err != nil {
				return Result{}, ErrUnavailable // 封闭新出站并统一停止。
			}
		case "RESULT":
			result, err := bridgeResult(frame, runKey, ready, nil)
			if err != nil {
				return Result{}, err
			}
			// 结果必须是末帧：确认 EOF 与正常退出，额外帧一律失败关闭。
			if err := sess.finish(ctx); err != nil {
				return Result{}, err
			}
			return result, nil
		default:
			return Result{}, ErrInvalid
		}
	}
}

func buildStartParams(e Execution, p RunStartParams) map[string]any {
	claim := e.Binding.Claim
	plan := e.Config.HarnessPlan
	var role any
	if p.AgentRole != nil {
		role = json.RawMessage(*p.AgentRole)
	}
	materials := rawList(p.Materials)
	skills := rawList(p.Skills)
	mcpTools := rawList(p.MCPTools)
	return map[string]any{
		"schema_version": FrozenSchemaVersion,
		"run_key": map[string]any{
			"task_id": claim.Task, "attempt_id": claim.Attempt,
			"claim_id": claim.ID, "epoch": claim.Epoch,
		},
		"effective_config_ref": e.Config.Ref,
		"runtime_profile_ref":  plan.RuntimeProfile,
		"model_ref":            e.Config.Model,
		"system_instruction":   p.SystemInstruction,
		"agent_role":           role,
		"user_instruction":     p.UserInstruction,
		"materials":            materials,
		"skills":               skills,
		"mcp_tools":            mcpTools,
		"builtin_tool_keys":    []string{},
		"workspace_handle":     p.WorkspaceHandle,
	}
}

func rawList(items []json.RawMessage) []any {
	out := make([]any, 0, len(items))
	for _, item := range items {
		out = append(out, json.RawMessage(item))
	}
	return out
}

// 事件帧按固定脱敏摘要、连续序号与 READY 首帧唯一校验；原文不进入事件或日志。
func validateBridgeEvent(raw map[string]any, wantRunKey any, sequence *int64, ready *bool) (Event, error) {
	if !sameBridgeRunKey(raw["run_key"], wantRunKey) || *sequence >= maxEpoch-1 ||
		!bridgeIntEquals(raw["sequence"], *sequence+1) {
		return Event{}, ErrInvalid
	}
	kind, kindOK := raw["kind"].(string)
	summary, summaryOK := raw["summary"].(string)
	fixed, known := eventSummary(kind)
	if !kindOK || !known || !summaryOK || summary != fixed ||
		utf8.RuneCountInString(summary) > bridgeMaxSummary ||
		(*ready && kind == "READY") || (!*ready && kind != "READY") {
		return Event{}, ErrInvalid
	}
	*sequence++
	if kind == "READY" {
		*ready = true
	}
	// 此处只生成内部事件关联标识，权威幂等键由事件发射器按键域派生。
	id, err := requestID()
	if err != nil {
		return Event{}, ErrUnavailable
	}
	return Event{ID: id, Epoch: wantRunKey.(map[string]any)["epoch"].(int64), Sequence: *sequence + 1,
		Type: "PROGRESS", Summary: kind + ": " + fixed}, nil
}

func sameBridgeRunKey(value, want any) bool {
	got, ok := value.(map[string]any)
	w, okWant := want.(map[string]any)
	if !ok || !okWant || !bridgeShape(got, "task_id", "attempt_id", "claim_id", "epoch") {
		return false
	}
	for _, field := range []string{"task_id", "attempt_id", "claim_id"} {
		s, ok := got[field].(string)
		if !ok || !bridgeKey(s) || s != w[field] {
			return false
		}
	}
	epoch, ok := w["epoch"].(int64)
	return ok && epoch > 0 && epoch <= maxEpoch && bridgeIntEquals(got["epoch"], epoch)
}

// bridgeFailureCause 把帧原因与上游诊断合成原因链，不改可展示描述。
func bridgeFailureCause(reason any, cause error) error {
	text, ok := reason.(string)
	if !ok {
		return cause
	}
	return errors.Join(cause, artifactReason("bridge result reason "+text))
}

// 结果帧是本地运行结果，不等同任务终态；STOPPED 不自动解释为取消。
func bridgeResult(raw map[string]any, wantRunKey any, ready bool, cause error) (Result, error) {
	if !sameBridgeRunKey(raw["run_key"], wantRunKey) {
		return Result{}, ErrInvalid
	}
	refs, ok := bridgeRefs(raw["artifact_refs"])
	evidence, evidenceOK := bridgeIds(raw["evidence_refs"])
	if !ok || !evidenceOK || len(evidence) == 0 {
		return Result{}, ErrUnavailable
	}
	// 这里只核对受信桥接的协议与引用结构，不能用本地进程退出替代权威证据核验。
	epoch := wantRunKey.(map[string]any)["epoch"].(int64)
	reason := raw["reason"]
	switch raw["state"] {
	case "COMPLETED":
		if !ready || reason != nil || len(refs) == 0 {
			return Result{}, ErrUnavailable
		}
		return Result{Epoch: epoch, Outcome: "SUCCEEDED", Artifacts: refs}, nil
	case "FAILED":
		if reason != "PREPARE_FAILED" && reason != "RUNTIME_FAILED" {
			return Result{}, ErrUnavailable
		}
		// 失败码不再固定 500001：按帧原因与上游诊断组成的原因链选登记码。
		// 授权依赖不可用取 503002，确定权限拒绝取 403001，其余按 500001。
		// 领取纪元只用于围栏，不能作为失败原因上报。
		code, message, ok := specconst.CodeOf(BridgeFault(bridgeFailureCause(reason, cause)))
		if !ok || message == "" {
			return Result{}, ErrUnavailable
		}
		return Result{Epoch: epoch, Outcome: "FAILED", Artifacts: refs,
			Failure: int64Ptr(int64(code))}, nil
	default:
		// UNKNOWN、STOPPED 或缺失证据不允许映射为治理终态。
		return Result{}, ErrUnavailable
	}
}

func bridgeRefs(v any) ([]Ref, bool) {
	list, ok := v.([]any)
	if !ok || len(list) > 100 {
		return nil, false
	}
	out := make([]Ref, 0, len(list))
	seen := map[Ref]bool{}
	for _, item := range list {
		r, ok := bridgeRef(item)
		if !ok || seen[r] {
			return nil, false
		}
		seen[r] = true
		out = append(out, r)
	}
	return out, true
}

// 证据与调用引用是不含正文的不透明标识，对应输出 Schema 的 $defs/ids。
func bridgeIds(v any) ([]string, bool) {
	list, ok := v.([]any)
	if !ok || len(list) > 100 {
		return nil, false
	}
	out := make([]string, 0, len(list))
	seen := map[string]bool{}
	for _, item := range list {
		s, ok := item.(string)
		if !ok || !bridgeKey(s) || seen[s] {
			return nil, false
		}
		seen[s] = true
		out = append(out, s)
	}
	return out, true
}

func bridgeRef(value any) (Ref, bool) {
	obj, ok := value.(map[string]any)
	if !ok || !bridgeShape(obj, "id", "version_id", "digest") {
		return Ref{}, false
	}
	idValue, ok1 := obj["id"].(string)
	ver, ok2 := obj["version_id"].(string)
	digest, ok3 := obj["digest"].(string)
	r := Ref{ID: idValue, Version: ver, Digest: digest}
	return r, ok1 && ok2 && ok3 && r.valid() && bridgeKey(r.ID) && bridgeKey(r.Version)
}

func int64Ptr(v int64) *int64 { return &v }

func bridgeShape(obj map[string]any, keys ...string) bool {
	if len(obj) != len(keys) {
		return false
	}
	for _, k := range keys {
		if _, ok := obj[k]; !ok {
			return false
		}
	}
	return true
}

func bridgeIntEquals(v any, want int64) bool {
	n, ok := v.(json.Number)
	if !ok {
		return false
	}
	i, err := n.Int64()
	return err == nil && i == want
}

// 拒绝重复 JSON 字段（包括嵌套对象）和尾随数据；精确保留数值，防止浮点舍入错配 epoch。
func bridgeObject(line []byte) (map[string]any, error) {
	if !utf8.Valid(line) {
		return nil, ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(line))
	d.UseNumber()
	v, err := bridgeValue(d, 0)
	obj, ok := v.(map[string]any)
	if err != nil || !ok {
		return nil, ErrInvalid
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, ErrInvalid
	}
	return obj, nil
}

// 输出 Schema 的 4 条 if/then 状态—原因组合，不放宽为「有原因即可」。
func validStateReason(state, reason any) bool {
	switch state {
	case "COMPLETED":
		return reason == nil
	case "FAILED":
		return reason == "PREPARE_FAILED" || reason == "RUNTIME_FAILED"
	case "STOPPED":
		return reason == "STOP_REQUESTED"
	case "UNKNOWN":
		return reason == "OUTCOME_UNKNOWN"
	default:
		return false
	}
}

// EVENT 分支只额外允许两个可选引用字段，其余未定义字段一律拒绝。
func frameShape(obj map[string]any, required, optional []string) bool {
	for _, k := range required {
		if _, ok := obj[k]; !ok {
			return false
		}
	}
	for k := range obj {
		if !slices.Contains(required, k) && !slices.Contains(optional, k) {
			return false
		}
	}
	return true
}

// 单向帧解码：拒绝重复键、尾随数据、RPC 形状、未知版本与未知帧型。
func bridgeDecode(line []byte) (map[string]any, error) {
	obj, err := bridgeObject(line)
	if err != nil || len(line) > bridgeMaxFrame || !bridgeIntEquals(obj["schema_version"], bridgeProtocolVersion) {
		return nil, ErrInvalid
	}
	switch obj["frame_type"] {
	case "EVENT":
		if !frameShape(obj, []string{"schema_version", "frame_type", "run_key", "sequence", "kind", "summary"},
			[]string{"invocation_refs", "artifact_refs"}) {
			return nil, ErrInvalid
		}
		if _, ok := obj["sequence"].(json.Number); !ok {
			return nil, ErrInvalid
		}
		if _, ok := obj["kind"].(string); !ok {
			return nil, ErrInvalid
		}
		summary, ok := obj["summary"].(string)
		if !ok || utf8.RuneCountInString(summary) > bridgeMaxSummary {
			return nil, ErrInvalid // 摘要超限不截断降级，直接阻断出站。
		}
		if ids, exists := obj["invocation_refs"]; exists {
			if _, ok := bridgeIds(ids); !ok {
				return nil, ErrInvalid
			}
		}
		if refs, exists := obj["artifact_refs"]; exists {
			if _, ok := bridgeRefs(refs); !ok {
				return nil, ErrInvalid
			}
		}
	case "RESULT":
		if !bridgeShape(obj, "schema_version", "frame_type", "run_key", "state", "artifact_refs",
			"evidence_refs", "reason") {
			return nil, ErrInvalid
		}
		if _, ok := bridgeRefs(obj["artifact_refs"]); !ok {
			return nil, ErrInvalid
		}
		if _, ok := bridgeIds(obj["evidence_refs"]); !ok {
			return nil, ErrInvalid
		}
		if !validStateReason(obj["state"], obj["reason"]) {
			return nil, ErrInvalid
		}
	default:
		return nil, ErrInvalid
	}
	return obj, nil
}

func bridgeValue(d *json.Decoder, depth int) (any, error) {
	if depth > 32 {
		return nil, ErrInvalid
	}
	t, err := d.Token()
	if err != nil {
		return nil, ErrInvalid
	}
	switch t {
	case json.Delim('{'):
		obj := map[string]any{}
		for d.More() {
			k, err := d.Token()
			name, ok := k.(string)
			if err != nil || !ok {
				return nil, ErrInvalid
			}
			if _, exists := obj[name]; exists {
				return nil, ErrInvalid
			}
			v, err := bridgeValue(d, depth+1)
			if err != nil {
				return nil, err
			}
			obj[name] = v
		}
		if end, err := d.Token(); err != nil || end != json.Delim('}') {
			return nil, ErrInvalid
		}
		return obj, nil
	case json.Delim('['):
		list := []any{}
		for d.More() {
			v, err := bridgeValue(d, depth+1)
			if err != nil {
				return nil, err
			}
			list = append(list, v)
		}
		if end, err := d.Token(); err != nil || end != json.Delim(']') {
			return nil, ErrInvalid
		}
		return list, nil
	default:
		return t, nil
	}
}

type bridgeRead struct {
	frame map[string]any
	err   error
}

// bridgeSession 的协议状态由 Run 单独持有；读取线程只做有界 IO 和帧解码。
// 没有与请求/取消竞争的 pending map 或回调，也不允许编号事件被静默丢弃。
type bridgeSession struct {
	cmd      *exec.Cmd
	stdin    *os.File
	stdout   *os.File
	frames   chan bridgeRead
	stopRead chan struct{}
	readDone chan struct{}
	waitDone chan struct{}
	waitErr  error
}

func (r *BridgeRuntime) spawn(ctx context.Context, description []byte) (*bridgeSession, error) {
	if ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	cmd := exec.Command(r.NodeBin, r.BridgeScript)
	isolateBridgeProcess(cmd)
	env := []string{}
	for k, v := range r.Env {
		if k == "" || strings.ContainsAny(k, "=\x00") || strings.ContainsAny(v, "\x00") {
			return nil, ErrInvalid
		}
		env = append(env, k+"="+v)
	}
	cmd.Env = env
	cmd.Dir = r.Workspace
	// 自行持有管道：Wait 不依赖读线程结束，也不等待可能继承 stdio 的 SDK 后代。
	childIn, stdin, err := os.Pipe()
	if err != nil {
		return nil, ErrUnavailable
	}
	defer childIn.Close()
	stdout, childOut, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		return nil, ErrUnavailable
	}
	defer childOut.Close()
	cmd.Stdin, cmd.Stdout = childIn, childOut
	// Stderr=nil 直接接 devnull，不建立额外复制协程；诊断不透传。
	if ctx.Err() != nil || cmd.Start() != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, ErrUnavailable
	}
	s := &bridgeSession{cmd: cmd, stdin: stdin, stdout: stdout, frames: make(chan bridgeRead, 1),
		stopRead: make(chan struct{}), readDone: make(chan struct{}), waitDone: make(chan struct{})}
	go s.read()
	go func() {
		s.waitErr = cmd.Wait()
		close(s.waitDone)
	}()
	if err := s.writeInput(ctx, description); err != nil {
		s.close()
		return nil, err
	}
	return s, nil
}

func (s *bridgeSession) read() {
	defer close(s.readDone)
	defer close(s.frames)
	r := bufio.NewReaderSize(s.stdout, bridgeMaxFrame+1)
	for {
		// ReadSlice 不会累积无换行的任意长度输入；上限不包含 LF，与 Node 对齐。
		line, err := r.ReadSlice('\n')
		var frame map[string]any
		switch {
		case err == nil:
			frame, err = bridgeDecode(line[:len(line)-1])
		case err == io.EOF && len(line) == 0:
		default:
			err = ErrInvalid // 超长、截断、非法帧均不可作为有效回执。
		}
		select {
		case s.frames <- bridgeRead{frame, err}:
		case <-s.stopRead:
			return
		}
		if err != nil {
			return
		}
	}
}

// 唯一描述一次写出后关闭输入；写入不确认、不重传，也不与取消 RPC 竞争。
func (s *bridgeSession) writeInput(ctx context.Context, raw []byte) error {
	ctx, cancel := context.WithTimeout(ctx, bridgeIOWindow)
	defer cancel()
	if len(raw) == 0 || len(raw) > bridgeMaxFrame {
		return ErrInvalid
	}
	if ctx.Err() != nil {
		return ErrUnavailable
	}
	// 本地管道同样可能被失联/不读 stdin 的入口阻塞。用 deadline 和取消唤醒写入。
	deadline, _ := ctx.Deadline()
	if err := s.stdin.SetWriteDeadline(deadline); err != nil {
		return ErrUnavailable
	}
	wakeup := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = s.stdin.SetWriteDeadline(time.Now())
		close(wakeup)
	})
	n, err := s.stdin.Write(append(raw, '\n'))
	if !stop() {
		<-wakeup
	}
	if err != nil || n != len(raw)+1 {
		return ErrUnavailable
	}
	_ = s.stdin.Close() // 输入关闭界定本次唯一描述的结束。
	return nil
}

func (s *bridgeSession) receive(ctx context.Context) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case v, ok := <-s.frames:
		if !ok {
			return nil, io.EOF
		}
		return v.frame, v.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// 终态之后不再允许任何帧（包括重复结果/事件）。仅 EOF 和正常退出结束会话。
func (s *bridgeSession) finish(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, bridgeIOWindow)
	defer cancel()
	if _, err := s.receive(ctx); err != io.EOF {
		return ErrUnavailable
	}
	select {
	case <-s.waitDone:
		if s.waitErr == nil && ctx.Err() == nil {
			return nil
		}
	case <-ctx.Done():
	}
	return ErrUnavailable
}

// 可信运行时先停止原实例进程组，再由有界回收强制清理；不等待入口自报已停止。
// 进程组清理是尽力而为，不能证明 SDK 后代或外部调用已结束。
func (s *bridgeSession) close() {
	_ = s.stdin.Close()
	close(s.stopRead)
	_ = s.stdout.Close()
	select {
	case <-s.waitDone:
	default:
		stopBridgeProcess(s.cmd)
		select {
		case <-s.waitDone:
		case <-time.After(bridgeReclaimWindow):
			terminateBridgeProcess(s.cmd)
			<-s.waitDone
		}
	}
	<-s.readDone
}
