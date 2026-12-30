package worker

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	idle          = "IDLE"
	polling       = "POLL_PENDING"
	claimed       = "CLAIMED"
	executing     = "EXECUTION_UNCERTAIN"
	resultPending = "RESULT_PENDING"
	held          = "HELD"
)

type Command struct {
	Key string    `json:"key"`
	At  time.Time `json:"created_at"`
}

// 命令键由五元键域派生；落盘的原键在重放时不重新生成。
func newCommand(d KeyDomain) (Command, error) {
	k, e := commandKey(d)
	return Command{k, time.Now().UTC()}, e
}

// 新领取窗口取一次窗口目标前缀，随后同一窗口按原键顺序轮询、不逐次签发。
// 窗口结束后的下一次领取生成新前缀，保证每有效领取独占原键。
func newPollCommand(scope Scope) (Command, error) {
	prefix, e := requestID()
	if e != nil {
		return Command{}, e
	}
	return newCommand(commandDomain(scope, "CLAIM_POLL", "worker-claims:"+prefix))
}
func (c Command) valid() bool { return keyPattern.MatchString(c.Key) && !c.At.IsZero() }
func (c Command) within(window time.Duration) bool {
	age := time.Since(c.At)
	return c.valid() && age >= 0 && age <= window
}

// ExecutionRefs 仅保存通过权威读回校验的模型坐标；旧版日志可能没有这部分。
// 无 Harness plan 时 RuntimeProfile 为零值。
type ExecutionRefs struct {
	Model          Ref    `json:"model_resource_ref"`
	LogicalModel   string `json:"logical_model_id"`
	RuntimeProfile Ref    `json:"runtime_profile_ref,omitzero"`
}

// ReconciliationAnchor 是一次执行的只读对账坐标，不代表仍有执行授权。
type ReconciliationAnchor struct {
	Scope                Scope
	Task, Attempt, Claim string
	Epoch                int64
	Invocation           string
	Config               Ref
	ExecutionRefs
}

// ClaimFence 只保存领取坐标与锁定配置引用，不含任务输入、指令、材料或凭据。
// 这是落盘状态的唯一领取事实，恢复时不能据此重建提示词或重启运行时。
type ClaimFence struct {
	Claim  Claim `json:"claim"`
	Config Ref   `json:"effective_runtime_config_ref"`
}

type State struct {
	Version int         `json:"version"`
	Scope   Scope       `json:"scope"`
	Origin  string      `json:"origin"`
	Phase   string      `json:"phase"`
	Fence   *ClaimFence `json:"claim_fence,omitempty"`
	Poll    *Command    `json:"poll,omitempty"`
	// Job 只在进程内存传递，json:"-" 保证指令全文与材料不进入 state.json。
	Job    *Pull    `json:"-"`
	Start  *Command `json:"start,omitempty"`
	Event  *Event   `json:"event,omitempty"`
	Renew  *Command `json:"renew,omitempty"`
	Report *Command `json:"report,omitempty"`
	Result *Result  `json:"result,omitempty"`
	// 单模型路径在首次可能出站前持久化调用键，未知结果保留原键。
	Invocation    string         `json:"invocation,omitempty"`
	ExecutionRefs *ExecutionRefs `json:"execution_refs,omitempty"`
}

// claim 返回持久化围栏中的领取坐标，供心跳与续租在恢复后使用。
func (s State) claim() *Claim {
	if s.Fence == nil {
		return nil
	}
	return &s.Fence.Claim
}

// ReconciliationAnchor 从快照返回对账所需的副本，不包含任务输入或凭据。
// 没有模型坐标的旧状态不返回完整锚点，仅保留调用键与围栏。
func (s State) ReconciliationAnchor() (ReconciliationAnchor, bool) {
	if s.ExecutionRefs == nil || s.Fence == nil || !s.Fence.Claim.valid() {
		return ReconciliationAnchor{}, false
	}
	c := s.Fence.Claim
	return ReconciliationAnchor{
		Scope: s.Scope, Task: c.Task, Attempt: c.Attempt, Claim: c.ID, Epoch: c.Epoch,
		Invocation: s.Invocation, Config: s.Fence.Config, ExecutionRefs: *s.ExecutionRefs,
	}, true
}

func (s State) valid() bool {
	if s.Version != 1 || !s.Scope.Valid() || s.Origin == "" {
		return false
	}
	if s.Invocation != "" && !keyPattern.MatchString(s.Invocation) {
		return false
	}
	if (s.Invocation != "" || s.ExecutionRefs != nil) && s.Phase != executing && s.Phase != held && s.Phase != resultPending {
		return false
	}
	if s.Phase == idle {
		return s.Poll == nil && s.Fence == nil && s.Start == nil && s.Event == nil && s.Renew == nil && s.Report == nil && s.Result == nil
	}
	if s.Poll == nil || !s.Poll.valid() {
		return false
	}
	if s.Phase == polling {
		return s.Fence == nil && s.Start == nil && s.Event == nil && s.Renew == nil && s.Report == nil && s.Result == nil
	}
	// 领取后的状态只凭围栏校验，落盘结构不含任务输入与指令。
	if s.Fence == nil || !s.Fence.Claim.valid() || !s.Fence.Config.valid() ||
		s.Start == nil || !s.Start.valid() || s.Event == nil || !id(s.Event.ID) ||
		s.Event.Epoch != s.Fence.Claim.Epoch || s.Event.Sequence != 1 ||
		s.Event.Type != "STARTED" || s.Event.Summary != "Harness execution starting" ||
		(s.Renew != nil && !s.Renew.valid()) {
		return false
	}
	if x := s.ExecutionRefs; x != nil {
		if !x.Model.valid() || !id(x.LogicalModel) || (s.Fence.Config.Version == "v2" && !x.RuntimeProfile.valid()) ||
			(s.Fence.Config.Version != "v2" && x.RuntimeProfile != (Ref{})) {
			return false
		}
	}
	switch s.Phase {
	case claimed, executing:
		return s.Report == nil && s.Result == nil
	case resultPending:
		return s.Report != nil && s.Report.valid() && s.Result != nil && s.Result.valid() && s.Result.Epoch == s.Fence.Claim.Epoch
	case held:
		return (s.Report == nil && s.Result == nil) || (s.Report != nil && s.Report.valid() && s.Result != nil && s.Result.valid() && s.Result.Epoch == s.Fence.Claim.Epoch)
	}
	return false
}

// Journal 是单一本地持久化命令日志，不是任务数据库的副本。
// 目录必须是私有的，且由本进程独占。
// 不存储网关访问令牌、供应方原始响应、完整提示词或可执行代码。
// job 只在进程内存保存领取输入，进程重启后不重建、不重放。
type Journal struct {
	mu        sync.Mutex
	dir, path string
	lock      *os.File
	state     State
	job       *Pull
	failed    bool
}

func OpenJournal(dir, origin string, scope Scope) (*Journal, error) {
	if !filepath.IsAbs(dir) || !scope.Valid() || origin == "" {
		return nil, ErrInvalid
	}
	if e := os.MkdirAll(dir, 0700); e != nil {
		return nil, ErrUnavailable
	}
	st, e := os.Lstat(dir)
	if e != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 || st.Mode().Perm()&0077 != 0 {
		return nil, ErrInvalid
	}
	resolved, e := filepath.EvalSymlinks(dir)
	if e != nil || resolved != filepath.Clean(dir) {
		return nil, ErrInvalid
	}
	// 非普通文件必须在打开后检查真实 inode，而不是先检查路径再打开。
	// 非阻塞标志确保错误放置的 FIFO 不会在检查前挂住启动。
	flags := os.O_CREATE | os.O_RDWR | syscall.O_NOFOLLOW | syscall.O_NONBLOCK
	lf, e := os.OpenFile(filepath.Join(dir, "worker.lock"), flags, 0600)
	if e != nil {
		return nil, ErrUnavailable
	}
	fail := func(err error) (*Journal, error) { lf.Close(); return nil, err }
	st, e = lf.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return fail(ErrInvalid)
	}
	if e = syscall.Flock(int(lf.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		return fail(ErrHeld)
	}
	j := &Journal{
		dir: dir, path: filepath.Join(dir, "state.json"), lock: lf,
		state: State{Version: 1, Scope: scope, Origin: origin, Phase: idle},
	}
	f, e := os.OpenFile(j.path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(e, os.ErrNotExist) {
		if e = j.persist(j.state); e != nil {
			return fail(e)
		}
		return j, nil
	}
	if e != nil {
		return fail(ErrUnavailable)
	}
	st, e = f.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		f.Close()
		return fail(ErrInvalid)
	}
	raw, e := io.ReadAll(io.LimitReader(f, (4<<20)+1))
	f.Close()
	if e != nil || len(raw) > 4<<20 {
		return fail(ErrInvalid)
	}
	// 旧版含 job 字段的状态会被严格解码拒绝，按 HELD 失败关闭不兼容读取。
	// 禁止字段复核同时覆盖指令、材料、密钥与原始响应，不尝试剥离后继续运行。
	var v State
	if strict(raw, &v) != nil || !v.valid() || v.Scope != scope || v.Origin != origin {
		return fail(ErrHeld)
	}
	for _, field := range forbiddenJournalFields {
		if strings.Contains(string(raw), field) {
			return fail(ErrHeld)
		}
	}
	// 崩溃恢复时 claimed 缺少内存 Pull，转 HELD 不重复启动运行时。
	if v.Phase == claimed {
		v.Phase = held
		if !v.valid() || j.persist(v) != nil {
			return fail(ErrHeld)
		}
	}
	j.state = v
	return j, nil
}
func (j *Journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.lock == nil {
		return nil
	}
	e := j.lock.Close()
	j.lock = nil
	return e
}
func (j *Journal) Snapshot() (State, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.failed || j.lock == nil {
		return State{}, ErrHeld
	}
	// 先做落盘结构的深拷贝，再注入内存领取输入供运行循环使用。
	var v State
	b, e := json.Marshal(j.state)
	if e != nil || json.Unmarshal(b, &v) != nil {
		return State{}, ErrHeld
	}
	v.Job = clonePull(j.job)
	return v, nil
}
func (j *Journal) Change(fn func(*State) error) error {
	return j.change(fn, "")
}

// finishReport 只由 Runner 在核对权威终态回执后调用，不用于解除 HELD。
func (j *Journal) finishReport(reportKey string) error {
	return j.change(func(s *State) error { reset(s); return nil }, reportKey)
}

func (s State) permits(v State, reportKey string) bool {
	if reportKey != "" {
		return s.Phase == resultPending && s.Report.Key == reportKey && v.Phase == idle
	}
	switch s.Phase {
	case executing:
		if v.Phase != executing && v.Phase != resultPending && v.Phase != held {
			return false
		}
	case resultPending:
		if v.Phase != resultPending && v.Phase != held {
			return false
		}
	case held:
		if v.Phase != held {
			return false
		}
	default:
		if v.Phase != executing {
			// 不能事后为旧日志或启动前的 HELD 补造坐标。
			return v.ExecutionRefs == nil && v.Invocation == ""
		}
		return s.Phase == claimed && v.ExecutionRefs != nil && s.sameExecutionClaim(v)
	}
	if !(s.Phase == executing && v.Phase == resultPending) && !s.sameReport(v) {
		return false
	}
	return s.sameExecutionClaim(v) && s.Invocation == v.Invocation &&
		(s.ExecutionRefs == v.ExecutionRefs || (s.ExecutionRefs != nil && v.ExecutionRefs != nil && *s.ExecutionRefs == *v.ExecutionRefs))
}

// 完成命令落盘后，不能换键、延长重放窗口或替换原请求体。
func (s State) sameReport(v State) bool {
	if s.Report == nil || v.Report == nil {
		return s.Report == v.Report
	}
	return s.Report.Key == v.Report.Key && s.Report.At.Equal(v.Report.At) && reflect.DeepEqual(s.Result, v.Result)
}

// 续租允许更新到期时间，不能换掉原任务、尝试、租约标识、代次或配置引用。
// 比较只基于落盘围栏，不依赖进程内存中的任务输入。
func (s State) sameExecutionClaim(v State) bool {
	if s.Fence == nil || v.Fence == nil {
		return false
	}
	return s.Fence.Claim.same(v.Fence.Claim) && s.Fence.Config == v.Fence.Config
}

// clonePull 返回领取输入的内存副本，避免回调修改已落盘的围栏坐标。
func clonePull(p *Pull) *Pull {
	if p == nil {
		return nil
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return nil
	}
	var out Pull
	if json.Unmarshal(raw, &out) != nil {
		return nil
	}
	return &out
}

func (j *Journal) change(fn func(*State) error, reportKey string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.failed || j.lock == nil {
		return ErrHeld
	}
	// 从落盘结构克隆后注入内存领取输入，回调仍按原有 State 契约编写。
	var v State
	b, e := json.Marshal(j.state)
	if e != nil || json.Unmarshal(b, &v) != nil {
		return ErrHeld
	}
	v.Job = clonePull(j.job)
	if e = fn(&v); e != nil {
		return e
	}
	// 围栏是唯一落盘领取事实，不能由内存输入改写；两者漂移时拒绝提交。
	if v.Job != nil {
		if v.Job.Claim == nil || v.Job.Config == nil || v.Fence == nil ||
			!v.Fence.Claim.same(*v.Job.Claim) || v.Fence.Config != *v.Job.Config {
			return ErrInvalid
		}
	}
	// 回调可能把外部租约或结果指针放进 v。隔离回调引用后才提交，
	// 防止后续权威读回覆盖已落盘的内存状态，也防止恢复拿到未验证的任务 ID。
	b, e = json.Marshal(v)
	var committed State
	if e != nil || json.Unmarshal(b, &committed) != nil || !committed.valid() ||
		committed.Scope != j.state.Scope || committed.Origin != j.state.Origin ||
		!j.state.permits(committed, reportKey) {
		return ErrInvalid
	}
	if e = j.persist(committed); e != nil {
		j.failed = true
		return e
	}
	j.state = committed
	j.job = clonePull(v.Job)
	return nil
}

// 禁止字段用于复核落盘正文，防止任务输入、指令或凭据被误写入 state.json。
var forbiddenJournalFields = []string{
	`"job"`, `"input"`, `"instruction"`, `"user_instruction"`, `"system_instruction"`,
	`"rendered_instruction"`, `"materials"`, `"token"`, `"api_key"`, `"response"`,
	`"prompt"`, `"code"`, `"script"`,
	// 任务终态、账本事实与成果内容属于外部权威，不能成为恢复记录字段。
	`"task_status"`, `"ledger"`, `"billing"`, `"metering"`, `"artifact_content"`, `"content"`,
}

func (j *Journal) persist(v State) error {
	raw, e := json.Marshal(v)
	if e != nil || len(raw) > 4<<20 {
		return ErrInvalid
	}
	// 只保留围栏、命令键与对账引用；命中任一禁止字段即拒绝落盘。
	for _, field := range forbiddenJournalFields {
		if strings.Contains(string(raw), field) {
			return ErrInvalid
		}
	}
	f, e := os.CreateTemp(j.dir, ".state-")
	if e != nil {
		return ErrUnavailable
	}
	name := f.Name()
	defer os.Remove(name)
	if _, e = f.Write(raw); e != nil {
		f.Close()
		return ErrUnavailable
	}
	if e = f.Sync(); e != nil {
		f.Close()
		return ErrUnavailable
	}
	if e = f.Close(); e != nil {
		return ErrUnavailable
	}
	if e = os.Rename(name, j.path); e != nil {
		return ErrUnavailable
	}
	d, e := os.Open(j.dir)
	if e != nil {
		return ErrUnavailable
	}
	e = d.Sync()
	d.Close()
	if e != nil {
		return ErrUnavailable
	}
	return nil
}
func reset(s *State) { *s = State{Version: s.Version, Scope: s.Scope, Origin: s.Origin, Phase: idle} }
