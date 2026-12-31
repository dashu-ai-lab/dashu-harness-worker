// Package worker 实现单并发槽位的后台消费者，采用保守的崩溃恢复策略。
// 它既不负责维护权威任务状态，也不授予模型或工具访问权。
package worker

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

const maxEpoch int64 = 9007199254740991

// 冻结时间档（API 分册 §4.1–4.3）：只登记口径，不启用 20s 出口保护／40s 停止交付候选。
// 部署装配必须显式匹配这些值；隔离测试可注入更小的窗口，但不得提级为契约口径。
const (
	ClaimLease       = 90 * time.Second
	RenewInterval    = 10 * time.Second
	ClaimWindow      = 60 * time.Second
	RequestBudget    = 3 * time.Second
	ClockSkewBudget  = 1 * time.Second
	WindowTightening = 2 * time.Second
)

// ExecutionDeadlines 是一次执行的三项权威绝对截止，只在进程内传递。
// 它不是新的报文字段：当前权威读回契约未给出任务截止与原委托截止，
// 因此不得由本地计时、租约回执或后续续租隐式补出。
type ExecutionDeadlines struct {
	Task, Lease, Delegation time.Time
}

// EffectiveDeadline 按「任务截止、当前租约、原委托截止中最早者」取有效执行截止。
// 同一门禁判定的偏差预算只扣一次：1s 权威时钟偏差 + 2s 签发窗口收紧。
// 任一权威期限未知即失败关闭，不用本地计时或后续续租隐式补出截止。
func EffectiveDeadline(task, lease, delegation time.Time) (time.Time, bool) {
	for _, d := range []time.Time{task, lease, delegation} {
		if d.IsZero() {
			return time.Time{}, false
		}
	}
	earliest := task
	if lease.Before(earliest) {
		earliest = lease
	}
	if delegation.Before(earliest) {
		earliest = delegation
	}
	return earliest.Add(-(ClockSkewBudget + WindowTightening)), true
}

// 层间哨兵直接由登记码包构造，所有返回点天然携带码、安全描述与原因链。
// 500001 为明确内部异常，503002 为确认必需授权服务不可用；描述不含上游原文。
var (
	ErrInvalid = specconst.Fail(specconst.CodeInternalError, "invalid worker protocol data", nil)
	ErrHeld    = specconst.Fail(specconst.CodeInternalError,
		"original execution needs authoritative recovery; journal retained", nil)
	ErrUnavailable = specconst.Fail(specconst.CodeAuthorizationDown,
		"required worker dependency unavailable", nil)
	idPattern     = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)
	keyPattern    = regexp.MustCompile(`^[A-Za-z0-9_-]{16,128}$`)
	digestPattern = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
)

type Ref struct {
	ID      string `json:"id"`
	Version string `json:"version_id"`
	Digest  string `json:"digest"`
}

func (r Ref) valid() bool { return id(r.ID) && id(r.Version) && digestPattern.MatchString(r.Digest) }
func id(s string) bool    { return idPattern.MatchString(s) }

// KeyDomain 固定公共约定 K 的「租户＋环境＋可信调用者＋操作＋目标」五元键域。
// 规范化摘要不含令牌、追踪头或随机请求号，重试不换原键。
type KeyDomain struct {
	Tenant, Environment, Caller, Operation, Target string
}

func (d KeyDomain) valid() bool {
	return id(d.Tenant) && id(d.Environment) && id(d.Caller) && id(d.Operation) && id(d.Target)
}

// commandKey 以固定标签和有序五元数组派生稳定摘要，进程重启后仍可恢复原键。
// 不使用 map 或时间戳，避免摘要随序列化顺序与本地时钟漂移。
func commandKey(d KeyDomain) (string, error) {
	if !d.valid() {
		return "", ErrInvalid
	}
	raw, e := json.Marshal([]string{"worker-idempotency-v1",
		d.Tenant, d.Environment, d.Caller, d.Operation, d.Target})
	if e != nil {
		return "", ErrInvalid
	}
	sum := sha256.Sum256(raw)
	return "idk_" + hex.EncodeToString(sum[:]), nil
}

// commandDomain 只从已校验的部署作用域与登记操作构造键域，不接受任务数据自报调用者。
func commandDomain(s Scope, operation, target string) KeyDomain {
	return KeyDomain{Tenant: s.Tenant, Environment: s.Environment,
		Caller: s.Worker, Operation: operation, Target: target}
}

// requestID 只用于 X-Request-ID 等请求关联标识；每次重试必须更新，永不充当原键。
func requestID() (string, error) {
	var b [24]byte
	if _, e := rand.Read(b[:]); e != nil {
		return "", e
	}
	return hex.EncodeToString(b[:]), nil
}

type Selection struct {
	Kind  string   `json:"kind"`
	Ref   Ref      `json:"resource_ref"`
	Tools []string `json:"tool_keys"`
}
type Input struct {
	Kind        string      `json:"kind"`
	Project     string      `json:"project_ref,omitempty"`
	Instruction string      `json:"instruction"`
	Materials   []Ref       `json:"material_refs"`
	Mode        string      `json:"execution_mode"`
	Base        Ref         `json:"runtime_config_ref"`
	Resources   []Selection `json:"runtime_resources"`
}

func (i Input) valid() bool {
	if (i.Kind != "OPEN_TASK" && i.Kind != "REQUIREMENT") || (i.Kind == "REQUIREMENT" && !id(i.Project)) || (i.Project != "" && !id(i.Project)) || i.Mode != "BACKGROUND" || !i.Base.valid() || !utf8.ValidString(i.Instruction) || strings.TrimSpace(i.Instruction) == "" || utf8.RuneCountInString(i.Instruction) > 4096 || i.Materials == nil || len(i.Materials) > 100 || i.Resources == nil || len(i.Resources) > 100 {
		return false
	}
	for _, r := range i.Materials {
		if !r.valid() {
			return false
		}
	}
	seen := map[string]bool{}
	for _, s := range i.Resources {
		if !s.Ref.valid() || seen[s.Ref.ID] || s.Tools == nil || len(s.Tools) > 100 {
			return false
		}
		seen[s.Ref.ID] = true
		if s.Kind == "MCP" {
			if len(s.Tools) == 0 {
				return false
			}
		} else if (s.Kind != "SKILL" && s.Kind != "PLUGIN") || len(s.Tools) != 0 {
			return false
		}
		tools := map[string]bool{}
		for _, k := range s.Tools {
			if !id(k) || tools[k] {
				return false
			}
			tools[k] = true
		}
	}
	return true
}

type Claim struct {
	ID         string    `json:"claim_id"`
	Task       string    `json:"task_id"`
	Attempt    string    `json:"attempt_id"`
	Epoch      int64     `json:"epoch"`
	Expires    time.Time `json:"expires_at"`
	Delegation string    `json:"delegation_ref"`
}

func (c Claim) valid() bool {
	return id(c.ID) && id(c.Task) && id(c.Attempt) && c.Epoch > 0 && c.Epoch <= maxEpoch && !c.Expires.IsZero() && id(c.Delegation)
}
func (c Claim) same(other Claim) bool {
	return c.ID == other.ID && c.Task == other.Task && c.Attempt == other.Attempt && c.Epoch == other.Epoch && c.Delegation == other.Delegation
}

type Renewal struct {
	Claim
	NextAction string `json:"next_action"`
}

const (
	renewContinue = "CONTINUE"
	renewCancel   = "CANCEL"
)

func (v Renewal) validFor(c Claim) bool {
	return v.Claim.valid() && v.same(c) && (v.NextAction == renewContinue || v.NextAction == renewCancel)
}

type Pull struct {
	Claim  *Claim `json:"claim"`
	Input  *Input `json:"input"`
	Config *Ref   `json:"effective_runtime_config_ref"`
}

func (p *Pull) UnmarshalJSON(raw []byte) error {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil || len(obj) != 3 {
		return ErrInvalid
	}
	for _, k := range []string{"claim", "input", "effective_runtime_config_ref"} {
		if _, ok := obj[k]; !ok {
			return ErrInvalid
		}
	}
	type alias Pull
	var v alias
	if strict(raw, &v) != nil {
		return ErrInvalid
	}
	*p = Pull(v)
	return nil
}
func (p Pull) valid() bool {
	if p.Claim == nil {
		return p.Input == nil && p.Config == nil
	}
	return p.Claim.valid() && p.Input != nil && p.Input.valid() && p.Config != nil && p.Config.valid()
}

type Event struct {
	ID       string `json:"event_id"`
	Epoch    int64  `json:"epoch"`
	Sequence int64  `json:"sequence"`
	Type     string `json:"type"`
	Summary  string `json:"summary"`
}

// 报告契约的 event.summary 取 1–4096 个 UTF-8 字符，不按字节截断降级。
const (
	reportSummaryMin = 1
	reportSummaryMax = 4096
)

func (e Event) valid() bool {
	n := utf8.RuneCountInString(e.Summary)
	return utf8.ValidString(e.Summary) && n >= reportSummaryMin && n <= reportSummaryMax
}

// 受管事件固定脱敏摘要的唯一登记口径；运行循环与桥接适配不得各自维护副本。
// 完整提示词、工具原文、内部推理、秘密、令牌与供应方原始响应都不进入摘要。
var eventSummaries = map[string]string{
	"READY": "Execution prepared", "PROGRESS": "Execution in progress",
	"TOOL_OBSERVED": "Tool activity observed", "ARTIFACT_OBSERVED": "Artifact activity observed",
}

// eventSummary 返回该类别唯一可展示摘要；未知类别不生成摘要。
func eventSummary(kind string) (string, bool) {
	s, ok := eventSummaries[kind]
	return s, ok
}

// safeProgressSummary 只接受「类别: 固定摘要」，不放行原文、追踪字段或截断文本。
func safeProgressSummary(summary string) bool {
	for kind, text := range eventSummaries {
		if summary == kind+": "+text {
			return true
		}
	}
	return false
}

type Result struct {
	Epoch     int64  `json:"epoch"`
	Outcome   string `json:"outcome"`
	Artifacts []Ref  `json:"artifact_refs"`
	Failure   *int64 `json:"failure_code,omitempty"`
}

func (r Result) valid() bool {
	if r.Epoch < 1 || r.Epoch > maxEpoch || !terminal(r.Outcome) || (r.Outcome == "FAILED") != (r.Failure != nil) || r.Artifacts == nil || len(r.Artifacts) > 100 {
		return false
	}
	// 异步失败码与领取纪元无关；非六位编号不得写入上报请求。
	if r.Failure != nil && (*r.Failure < 100000 || *r.Failure > 999999) {
		return false
	}
	seen := map[Ref]bool{}
	for _, x := range r.Artifacts {
		if !x.valid() || seen[x] {
			return false
		}
		seen[x] = true
	}
	return true
}
func terminal(s string) bool { return s == "SUCCEEDED" || s == "FAILED" || s == "CANCELLED" }

type Task struct {
	ID        string    `json:"id"`
	Kind      string    `json:"kind"`
	Project   *string   `json:"project_ref"`
	Status    string    `json:"status"`
	Stage     string    `json:"stage"`
	Attempt   *string   `json:"attempt_id"`
	Mode      string    `json:"execution_mode"`
	Operation string    `json:"operation_id"`
	Materials []Ref     `json:"material_refs"`
	Artifacts []Ref     `json:"artifact_refs"`
	Sequence  int64     `json:"snapshot_sequence"`
	Updated   time.Time `json:"updated_at"`
	Actions   []string  `json:"allowed_actions"`
	Profile   string    `json:"runtime_profile"`
	Config    *Ref      `json:"runtime_config_ref"`
}

// STARTED 和终态回执都必须匹配领取时的不可变任务范围。
// 项目和材料来自已领取输入；即便任务 ID 与执行代次正确，也不能接受跨范围回执。
// Governance 的任务快照按原始输入投影材料，保留其顺序及重复引用。
func (t Task) matches(p Pull) bool {
	if p.Claim == nil || p.Input == nil || p.Config == nil || t.ID != p.Claim.Task ||
		t.Attempt == nil || *t.Attempt != p.Claim.Attempt || t.Config == nil || *t.Config != *p.Config {
		return false
	}
	// 空材料必须是显式空数组；缺失或 null 不能替代已核对的输入。
	return t.Kind == p.Input.Kind && t.Mode == "BACKGROUND" && t.Profile == "MODEL" &&
		sameProject(t.Project, p.Input.Project) && t.Materials != nil && slices.Equal(t.Materials, p.Input.Materials) &&
		id(t.Operation) && t.Sequence >= 0 && t.Sequence <= maxEpoch && !t.Updated.IsZero() &&
		t.Artifacts != nil && t.Actions != nil
}

// Scope 是部署和身份配置，不是员工身份声明。
type Scope struct {
	Tenant      string `json:"tenant"`
	Environment string `json:"environment"`
	Lane        string `json:"lane"`
	Worker      string `json:"worker"`
}

func (s Scope) Valid() bool { return id(s.Tenant) && id(s.Environment) && id(s.Lane) && id(s.Worker) }
