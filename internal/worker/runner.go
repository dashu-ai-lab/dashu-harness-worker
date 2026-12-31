package worker

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 运行时是部署时配置的可信适配器，不是由提示词选择的可执行程序。
// Check 必须只读，且缺少受治理的身份、网关或产物依赖时必须报错。
// Run 必须响应取消，仅返回可独立验证的终态报告。
// 失败、超时或进程退出都不能当作结果。
type Runtime interface {
	Check(context.Context) error
	Run(context.Context, Execution) (Result, error)
}

// EventRuntime 在受管进度事件下同步 Governance 事件接口；未实现时只返回终态。
type EventRuntime interface {
	Runtime
	RunWithEvents(context.Context, Execution, EventEmitter) (Result, error)
}

type progressEmitter struct {
	mu       sync.Mutex
	api      Coordination
	job      Pull
	scope    Scope
	sequence int64
	cancel   context.CancelCauseFunc
	failed   error
	closed   bool
}

// Emit 只发送脱敏的 PROGRESS 事件；每一事件使用独立的幂等键。
func (p *progressEmitter) Emit(ctx context.Context, ev Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.failed != nil || ctx.Err() != nil {
		return ErrUnavailable
	}
	if ev.Epoch != p.job.Claim.Epoch || ev.Sequence != p.sequence+1 ||
		ev.Type != "PROGRESS" || !safeProgressSummary(ev.Summary) {
		return p.fail(ErrInvalid)
	}
	id, err := commandKey(commandDomain(p.scope, "EVENT_PROGRESS",
		"claim:"+p.job.Claim.ID+":"+strconv.FormatInt(ev.Sequence, 10)))
	if err != nil {
		return p.fail(ErrUnavailable)
	}
	ev.ID = id
	task, err := p.api.Event(ctx, id, *p.job.Claim, ev)
	if err != nil {
		return p.fail(err)
	}
	if !task.matches(p.job) || task.Status != "RUNNING" || task.Sequence < ev.Sequence {
		return p.fail(ErrInvalid)
	}
	p.sequence = ev.Sequence
	return nil
}

func (p *progressEmitter) fail(err error) error {
	p.failed = err
	p.cancel(err)
	return err
}

func (p *progressEmitter) finish() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	return p.failed
}

// 可信停止信号同样由登记码包承载，errors.Is 判定与取消原因链保持不变。
var errStopRequested = specconst.Fail(specconst.CodeInternalError,
	"coordinator requested execution stop", nil)

type Runner struct {
	stepMu                   sync.Mutex
	api                      Coordination
	readback                 ExecutionReader
	runtime                  Runtime
	journal                  *Journal
	replay, margin, interval time.Duration
	// deadlines 仅在三项权威绝对截止完整读回时填充；当前读回契约不含任务与原委托截止，
	// 零值表示不宣称已取得有效执行截止，仍按租约安全边界与续租失败关闭出站。
	deadlines ExecutionDeadlines
}

func NewRunner(api Coordination, readback ExecutionReader, runtime Runtime, j *Journal, replay, margin, interval time.Duration) (*Runner, error) {
	if api == nil || readback == nil || runtime == nil || j == nil || replay <= 0 || replay > 24*time.Hour || margin <= 0 || interval <= 0 || margin >= replay {
		return nil, ErrInvalid
	}
	return &Runner{api: api, readback: readback, runtime: runtime, journal: j, replay: replay, margin: margin, interval: interval}, nil
}
func (r *Runner) leaseOK(c Claim) bool { return c.valid() && time.Until(c.Expires) > r.margin }

// gateDeadline 取租约安全边界与收紧后有效执行截止的较早者。
// 权威期限不完整时不补出截止；收紧只会提前封闭，绝不延长租约。
func (r *Runner) gateDeadline(c Claim) time.Time {
	gate := c.Expires.Add(-r.margin)
	if d, ok := EffectiveDeadline(r.deadlines.Task, r.deadlines.Lease, r.deadlines.Delegation); ok && d.Before(gate) {
		return d
	}
	return gate
}

// 任务中心恢复判断不是本地运行终态；WAIT/UNKNOWN/SAFE 与 RECONCILING
// 一律只保留原意图并转 HELD，不裁决终态、不自动重启或业务重试。
var recoveryStatus = map[string]bool{
	"WAIT": true, "UNKNOWN": true, "SAFE": true, "RECONCILING": true,
}

func (r *Runner) hold() error {
	if e := r.journal.Change(func(s *State) error { s.Phase = held; return nil }); e != nil {
		return e
	}
	return ErrHeld
}
func (r *Runner) within(c *Command) bool { return c != nil && c.within(r.replay) }

// 进程串行调用 Step。命令暂时失败时，原始命令键和请求体必须原样保留；
// 未解决前不得发起新的轮询。
func (r *Runner) Step(ctx context.Context) error {
	if !r.stepMu.TryLock() {
		return ErrHeld
	}
	defer r.stepMu.Unlock()
	if e := ctx.Err(); e != nil {
		return e
	}
	s, e := r.journal.Snapshot()
	if e != nil {
		return e
	}
	switch s.Phase {
	case held, executing:
		return ErrHeld
	case resultPending:
		return r.report(ctx, s)
	}
	// 依赖故障不得延长未解决命令的重放窗口。
	if (s.Phase == polling && !r.within(s.Poll)) || (s.Phase == claimed && !r.within(s.Start)) {
		return ErrHeld
	}
	if e = r.runtime.Check(ctx); e != nil {
		return ErrUnavailable
	}
	if e = ctx.Err(); e != nil {
		return e
	}
	if s.Phase == idle {
		cmd, e := newPollCommand(s.Scope)
		if e != nil {
			return ErrUnavailable
		}
		if e = r.journal.Change(func(s *State) error { s.Phase = polling; s.Poll = &cmd; return nil }); e != nil {
			return e
		}
		s, e = r.journal.Snapshot()
		if e != nil {
			return e
		}
	}
	if s.Phase == polling {
		if !r.within(s.Poll) {
			return ErrHeld
		}
		p, e := r.api.Pull(ctx, s.Poll.Key)
		if e != nil {
			return e
		}
		if !p.valid() {
			return ErrInvalid
		}
		if p.Claim == nil {
			return r.journal.Change(func(s *State) error { reset(s); return nil })
		}
		target := "claim:" + p.Claim.ID
		cmd, e := newCommand(commandDomain(s.Scope, "CLAIM_START", target))
		if e != nil {
			return ErrUnavailable
		}
		eventID, e := commandKey(commandDomain(s.Scope, "EVENT_STARTED", target+":1"))
		if e != nil {
			return ErrUnavailable
		}
		event := Event{eventID, p.Claim.Epoch, 1, "STARTED", "Harness execution starting"}
		if e = r.journal.Change(func(s *State) error { admit(s, p, cmd, event); return nil }); e != nil {
			return e
		}
		s, e = r.journal.Snapshot()
		if e != nil {
			return e
		}
	}
	if s.Phase != claimed {
		return ErrInvalid
	}
	return r.execute(ctx, s)
}

// admit 把领取输入留在内存，落盘只登记不可变的领取围栏与首次事件。
func admit(s *State, p Pull, cmd Command, event Event) {
	s.Phase, s.Job, s.Start, s.Event = claimed, &p, &cmd, &event
	s.Fence = &ClaimFence{Claim: *p.Claim, Config: *p.Config}
}

func (r *Runner) execute(ctx context.Context, s State) error {
	// 崩溃恢复后缺少内存领取输入，统一转 HELD，不重建提示词或重启运行时。
	if s.Job == nil || s.Job.Claim == nil {
		return r.hold()
	}
	// 重放原始轮询可能返回已过期的历史租约。发送 STARTED 或调用运行时前，
	// 必须重新查询当前授权。
	live, e := r.api.Read(ctx, *s.claim())
	if e != nil {
		return e
	}
	if !live.same(*s.claim()) || !r.leaseOK(live) || live.Expires.Before(s.claim().Expires) {
		return r.hold()
	}
	if e = r.journal.Change(func(s *State) error { s.Job.Claim, s.Fence.Claim = &live, live; return nil }); e != nil {
		return e
	}
	s, e = r.journal.Snapshot()
	if e != nil {
		return e
	}
	if !r.within(s.Start) {
		return r.hold()
	}
	task, e := r.api.Event(ctx, s.Start.Key, *s.claim(), *s.Event)
	if e != nil {
		return e
	}
	if !task.matches(*s.Job) || task.Status != "RUNNING" || task.Sequence < 1 {
		return r.hold()
	}
	// 任务取消后，历史 STARTED 回执本身不能作为启动依据。
	live, e = r.api.Read(ctx, *s.claim())
	if e != nil {
		return e
	}
	if !live.same(*s.claim()) || !r.leaseOK(live) || live.Expires.Before(s.claim().Expires) {
		return r.hold()
	}
	readCtx, stopRead := context.WithDeadline(ctx, live.Expires.Add(-r.margin))
	defer stopRead()
	binding, e := r.readback.ReadBinding(readCtx, live)
	if e != nil {
		return e
	}
	if !binding.matches(s.Scope, *s.Job, live) || !r.leaseOK(binding.Claim) {
		return r.hold()
	}
	config, e := r.readback.ReadConfig(readCtx, binding.Claim, binding.Config)
	if e != nil {
		return e
	}
	if !config.matches(s.Scope, *s.Job) || !config.digestMatches(s.Scope, binding) || readCtx.Err() != nil {
		return r.hold()
	}
	if h := config.HarnessPlan; h != nil && !supportsHarnessPlan(r.runtime, h) {
		return r.hold()
	}
	return r.runExecution(ctx, s, binding, config)
}

func (r *Runner) runExecution(ctx context.Context, s State, binding ExecutionBinding, config ExecutionConfig) error {
	// 两次授权查询不构成发送请求的原子授权。
	// 每次实际调用仍须由对应网关校验当时的授权。
	var invocation string
	var e error
	if _, ok := r.runtime.(*SingleModelRuntime); ok {
		invocation, e = commandKey(commandDomain(s.Scope, "MODEL_INVOCATION", "claim:"+binding.ID))
		if e != nil {
			return r.hold()
		}
	}
	refs := ExecutionRefs{Model: config.Model, LogicalModel: config.LogicalModel}
	if config.HarnessPlan != nil {
		refs.RuntimeProfile = config.HarnessPlan.RuntimeProfile
	}
	// 副作用前同步落盘已验证的对账坐标；Job.Config 已与两次权威读回匹配。
	if e = r.journal.Change(func(s *State) error {
		s.Job.Claim, s.Fence.Claim = &binding.Claim, binding.Claim
		s.Phase, s.Invocation, s.ExecutionRefs = executing, invocation, &refs
		return nil
	}); e != nil {
		return e
	}
	s, e = r.journal.Snapshot()
	if e != nil {
		return e
	}
	// 在首次可能产生副作用之前，对不确定状态标记执行 fsync。
	// 恢复时读到该标记，不会再次启动运行时。
	// 本地持久化本身可能耗尽租约剩余时间。
	if ctx.Err() != nil || !r.leaseOK(*s.claim()) {
		return r.hold()
	}
	executionCtx, cancel := context.WithCancelCause(ctx)
	done := make(chan error, 1)
	go func() { done <- r.heartbeat(executionCtx, cancel) }()
	exec := Execution{Scope: s.Scope, Job: *s.Job, Binding: binding, Config: config, Invocation: s.Invocation}
	var runErr, eventErr error
	var result Result
	if er, ok := r.runtime.(EventRuntime); ok {
		emitter := &progressEmitter{api: r.api, job: *s.Job, scope: s.Scope, sequence: 1, cancel: cancel}
		result, runErr = er.RunWithEvents(executionCtx, exec, emitter)
		eventErr = emitter.finish()
	} else {
		result, runErr = r.runtime.Run(executionCtx, exec)
	}
	cancel(nil)
	beatErr := <-done
	if runErr != nil || eventErr != nil || !result.valid() || result.Epoch != s.Job.Claim.Epoch {
		// 出站超时、外部副作用未决或未收到结果一律记为未知并保留原意图；
		// 不把未决当确定失败，也不改报正式依赖错误或重发新请求。
		return r.hold()
	}
	cmd, e := newCommand(commandDomain(s.Scope, "RESULT_REPORT", "claim:"+s.claim().ID))
	if e != nil {
		return r.hold()
	}
	if e = r.journal.Change(func(s *State) error { s.Phase = resultPending; s.Report = &cmd; s.Result = &result; return nil }); e != nil {
		return e
	}
	if beatErr != nil || ctx.Err() != nil {
		return ErrHeld
	}
	s, e = r.journal.Snapshot()
	if e != nil {
		return e
	}
	return r.report(ctx, s)
}
func (r *Runner) heartbeat(ctx context.Context, cancel context.CancelCauseFunc) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		s, e := r.journal.Snapshot()
		if e != nil {
			cancel(e)
			return e
		}
		left := time.Until(r.gateDeadline(*s.claim()))
		if left <= 0 {
			cancel(ErrHeld)
			return ErrHeld
		}
		wait := left / 3
		if wait > r.interval {
			wait = r.interval
		}
		if s.Renew == nil {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
		}
		if e = r.renew(ctx); e != nil {
			if errors.Is(e, errStopRequested) {
				// 停止运行时，再上报可独立验证的结果。
				cancel(errStopRequested)
				return nil
			}
			if ctx.Err() != nil {
				return nil
			}
			if !retryable(e) {
				cancel(e)
				return e
			}
			s, e = r.journal.Snapshot()
			if e != nil {
				cancel(e)
				return e
			}
			// 原续租请求从首次发送起仍在单次预算内、门禁尚未越界，才允许按原键重试；
			// 任一条件不满足即封闭出站，不以迟到更新或本地计时续活执行。
			if !r.within(s.Renew) || !s.Renew.within(RequestBudget) ||
				!r.leaseOK(*s.claim()) || time.Until(r.gateDeadline(*s.claim())) <= 0 {
				cancel(ErrHeld)
				return ErrHeld
			}
			pause := time.NewTimer(min(100*time.Millisecond, (time.Until(s.claim().Expires)-r.margin)/2))
			select {
			case <-ctx.Done():
				pause.Stop()
				return nil
			case <-pause.C:
			}
		}
	}
}
func (r *Runner) renew(ctx context.Context) error {
	s, e := r.journal.Snapshot()
	if e != nil {
		return e
	}
	if !r.leaseOK(*s.claim()) {
		return ErrHeld
	}
	if s.Renew == nil {
		c, e := newCommand(commandDomain(s.Scope, "CLAIM_RENEW", "claim:"+s.claim().ID))
		if e != nil {
			return ErrUnavailable
		}
		if e = r.journal.Change(func(s *State) error { s.Renew = &c; return nil }); e != nil {
			return e
		}
		s, e = r.journal.Snapshot()
		if e != nil {
			return e
		}
	}
	if !r.within(s.Renew) || !s.Renew.within(RequestBudget) {
		return ErrHeld
	}
	// 即使网络请求挂起，也不能超过收紧后的门禁截止与单次 3 秒预算的较早者。
	gate := r.gateDeadline(*s.claim())
	started := time.Now()
	limit := gate
	if budget := started.Add(RequestBudget); budget.Before(limit) {
		limit = budget
	}
	deadlineCtx, stop := context.WithDeadline(ctx, limit)
	defer stop()
	v, e := r.api.Renew(deadlineCtx, s.Renew.Key, *s.claim())
	// 门禁更新须在原请求自首次发送起的 3 秒预算内完成；不从收到回执时重新计时，
	// 不以迟到、超窗或失败的更新推定租约延长。
	if deadlineCtx.Err() != nil || time.Since(started) > RequestBudget ||
		!s.Renew.within(RequestBudget) || !gate.After(time.Now()) {
		return ErrHeld
	}
	if e != nil {
		return e
	}
	if !v.validFor(*s.claim()) {
		return ErrHeld
	}
	if v.NextAction == renewCancel {
		// 不采用停止指令中的到期时间，也不发送新的心跳。
		return errStopRequested
	}
	// 同一纪元内只有 CONTINUE 且租约截止严格前进才刷新当前许可。
	if !r.leaseOK(v.Claim) || !v.Expires.After(s.claim().Expires) {
		return ErrHeld
	}
	return r.journal.Change(func(s *State) error {
		s.Job.Claim, s.Fence.Claim = &v.Claim, v.Claim
		s.Renew = nil
		return nil
	})
}
func (r *Runner) report(ctx context.Context, s State) error {
	// 崩溃恢复后没有内存领取输入，不能自造任务快照来核对权威终态回执。
	if s.Job == nil {
		return r.hold()
	}
	if !r.within(s.Report) {
		return r.hold()
	}
	v, e := r.api.Complete(ctx, s.Report.Key, *s.claim(), *s.Result)
	if e != nil {
		return e
	}
	if !v.matches(*s.Job) {
		return r.hold()
	}
	if recoveryStatus[v.Status] {
		return r.hold()
	}
	if !terminal(v.Status) || v.Status != s.Result.Outcome {
		return r.hold()
	}
	if len(v.Artifacts) != len(s.Result.Artifacts) {
		return r.hold()
	}
	for i, a := range v.Artifacts {
		if a != s.Result.Artifacts[i] {
			return r.hold()
		}
	}
	return r.journal.finishReport(s.Report.Key)
}

// Loop 只使用原命令键执行有限重试。遇到不可重试的故障，立即停止消费者，
// 并保留日志，供有权限的运维人员恢复。
func (r *Runner) Loop(ctx context.Context, pollInterval time.Duration) error {
	return r.LoopObserved(ctx, pollInterval, nil)
}

// LoopObserved 报告每次完整迭代的结果，供进程更新就绪状态。
// 回调须立即返回，不能触发新的领取或改变失败分类。
func (r *Runner) LoopObserved(ctx context.Context, pollInterval time.Duration, observe func(error)) error {
	if pollInterval <= 0 {
		return ErrInvalid
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		e := r.Step(ctx)
		if observe != nil {
			observe(e)
		}
		if e != nil && !retryable(e) {
			if ctx.Err() != nil && !errors.Is(e, ErrHeld) {
				return nil
			}
			return e
		}
		timer := time.NewTimer(pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}
