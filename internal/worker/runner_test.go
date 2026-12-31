package worker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

const fixtureOrigin = "https://worker-test.invalid"

var fixtureScope = Scope{"tenant", "environment", "lane", "worker"}

func fixtureJob(expires time.Time) Pull {
	ref := Ref{"config", "v1", "sha256:" + strings.Repeat("a", 64)}
	return Pull{
		Claim:  &Claim{"claim1", "task1", "attempt1", 1, expires, "delegation1"},
		Input:  &Input{Kind: "OPEN_TASK", Instruction: "fixture", Materials: []Ref{}, Mode: "BACKGROUND", Base: ref, Resources: []Selection{}},
		Config: &ref,
	}
}

func fixtureTask(p Pull, status string) Task {
	return Task{ID: p.Claim.Task, Kind: p.Input.Kind, Status: status, Stage: status, Attempt: &p.Claim.Attempt, Mode: "BACKGROUND", Operation: "operation1", Materials: []Ref{}, Artifacts: []Ref{}, Sequence: 1, Updated: time.Now(), Actions: []string{}, Profile: "MODEL", Config: p.Config}
}

func fixtureResult() Result { return Result{Epoch: 1, Outcome: "SUCCEEDED", Artifacts: []Ref{}} }

type coordFixture struct {
	pull     func(string) (Pull, error)
	read     func(Claim) (Claim, error)
	renew    func(context.Context, string, Claim) (Renewal, error)
	event    func(string, Claim, Event) (Task, error)
	complete func(string, Claim, Result) (Task, error)
}

func (a coordFixture) Pull(_ context.Context, k string) (Pull, error) { return a.pull(k) }
func (a coordFixture) Read(_ context.Context, c Claim) (Claim, error) { return a.read(c) }
func (a coordFixture) Renew(ctx context.Context, k string, c Claim) (Renewal, error) {
	return a.renew(ctx, k, c)
}
func (a coordFixture) Event(_ context.Context, k string, c Claim, v Event) (Task, error) {
	return a.event(k, c, v)
}
func (a coordFixture) Complete(_ context.Context, k string, c Claim, v Result) (Task, error) {
	return a.complete(k, c, v)
}

type runtimeFixture struct {
	check error
	run   func(context.Context) (Result, error)
}

func (r runtimeFixture) Check(context.Context) error { return r.check }
func (r runtimeFixture) Run(ctx context.Context, _ Execution) (Result, error) {
	return r.run(ctx)
}

type executionFixture struct {
	binding func(Claim) (ExecutionBinding, error)
	config  func(Claim, Ref) (ExecutionConfig, error)
}

func (r executionFixture) ReadBinding(_ context.Context, c Claim) (ExecutionBinding, error) {
	return r.binding(c)
}
func (r executionFixture) ReadConfig(_ context.Context, c Claim, ref Ref) (ExecutionConfig, error) {
	return r.config(c, ref)
}

func fixtureBinding(c Claim, ref Ref) ExecutionBinding {
	return ExecutionBinding{Claim: c, Mode: "BACKGROUND", Config: ref, Worker: fixtureScope.Worker, Tenant: fixtureScope.Tenant, Employee: "employee1", Environment: fixtureScope.Environment, Lane: fixtureScope.Lane}
}

func fixtureConfig(ref Ref) ExecutionConfig {
	model := ref
	model.ID = "model"
	return ExecutionConfig{Ref: ref, Base: ref, Model: model, LogicalModel: "logical-model", Resources: []Selection{}, Dependencies: []Ref{}, Fences: []BindingFence{{model, "model-binding", 1}}, Engine: "HARNESS", Mode: "BACKGROUND", Environment: fixtureScope.Environment, Lane: fixtureScope.Lane, BindingGeneration: "generation1", PreviewExpires: time.Now().Add(-time.Hour)}
}

func validExecutionFixture() executionFixture {
	return executionFixture{
		binding: func(c Claim) (ExecutionBinding, error) { return fixtureBinding(c, *fixtureJob(c.Expires).Config), nil },
		config:  func(_ Claim, ref Ref) (ExecutionConfig, error) { return fixtureConfig(ref), nil },
	}
}

func canonicalTemp(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, "private-journal")
}

func openFixture(t *testing.T, path string) *Journal {
	t.Helper()
	j, err := OpenJournal(path, fixtureOrigin, fixtureScope)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close() })
	return j
}

func runnerFixture(t *testing.T, j *Journal, api coordFixture, rt runtimeFixture) *Runner {
	t.Helper()
	r, err := NewRunner(api, validExecutionFixture(), rt, j, time.Hour, 100*time.Millisecond, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func phase(t *testing.T, j *Journal, want string) State {
	t.Helper()
	s, err := j.Snapshot()
	if err != nil || s.Phase != want {
		t.Fatalf("journal phase %q, want %q: %v", s.Phase, want, err)
	}
	return s
}

func fixtureAnchor(job Pull, config ExecutionConfig, invocation string) ReconciliationAnchor {
	refs := ExecutionRefs{Model: config.Model, LogicalModel: config.LogicalModel}
	if config.HarnessPlan != nil {
		refs.RuntimeProfile = config.HarnessPlan.RuntimeProfile
	}
	return ReconciliationAnchor{Scope: fixtureScope, Task: job.Claim.Task, Attempt: job.Claim.Attempt,
		Claim: job.Claim.ID, Epoch: job.Claim.Epoch, Invocation: invocation, Config: config.Ref, ExecutionRefs: refs}
}

func assertJournalAnchor(t *testing.T, j *Journal, wantPhase string, want ReconciliationAnchor) {
	t.Helper()
	if got, ok := phase(t, j, wantPhase).ReconciliationAnchor(); !ok || got != want {
		t.Fatalf("anchor = %+v (%t), want %+v", got, ok, want)
	}
}

func rejectJournalAnchorChanges(t *testing.T, j *Journal, wantPhase string, want ReconciliationAnchor) {
	t.Helper()
	for _, tc := range []struct {
		name   string
		change func(*State)
	}{
		{"task", func(s *State) { s.Fence.Claim.Task = "other-task" }},
		{"attempt", func(s *State) { s.Fence.Claim.Attempt = "other-attempt" }},
		{"claim", func(s *State) { s.Fence.Claim.ID = "other-claim" }},
		{"epoch", func(s *State) {
			s.Fence.Claim.Epoch++
			s.Event.Epoch++
			if s.Result != nil {
				s.Result.Epoch++
			}
		}},
		{"config", func(s *State) { s.Fence.Config.ID = "other-config" }},
		{"model", func(s *State) { s.ExecutionRefs.Model.ID = "other-model" }},
		{"logical model", func(s *State) { s.ExecutionRefs.LogicalModel = "other-logical-model" }},
		{"runtime profile", func(s *State) {
			s.ExecutionRefs.RuntimeProfile = Ref{"other-profile", "v1", s.ExecutionRefs.Model.Digest}
		}},
		{"discard references", func(s *State) { s.ExecutionRefs = nil }},
		{"invocation", func(s *State) { s.Invocation = strings.Repeat("z", 24) }},
		{"reset", reset},
	} {
		err := j.Change(func(s *State) error { tc.change(s); return nil })
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("change %s in %s: %v, want ErrInvalid", tc.name, wantPhase, err)
		}
		assertJournalAnchor(t, j, wantPhase, want)
	}
}

func directFixture(job Pull) coordFixture {
	return coordFixture{
		pull:  func(string) (Pull, error) { return job, nil },
		read:  func(c Claim) (Claim, error) { return c, nil },
		event: func(string, Claim, Event) (Task, error) { return fixtureTask(job, "RUNNING"), nil },
	}
}

// 非空项目和材料也必须通过正向匹配，不可误拒合法受管任务。
// 每个有效领取独占 run_key、命令键、会话与读回配置，不热加载 effective_config_ref。
type claimCapturingRuntime struct {
	claims  []Claim
	configs []Ref
}

func (r *claimCapturingRuntime) Check(context.Context) error { return nil }
func (r *claimCapturingRuntime) Run(_ context.Context, e Execution) (Result, error) {
	r.claims = append(r.claims, e.Binding.Claim)
	r.configs = append(r.configs, e.Config.Ref)
	res := fixtureResult()
	res.Epoch = e.Binding.Claim.Epoch
	return res, nil
}

func TestNewClaimUsesFreshFenceAndResources(t *testing.T) {
	j := openFixture(t, canonicalTemp(t))
	first := fixtureJob(time.Now().Add(time.Hour))
	second := fixtureJob(time.Now().Add(time.Hour))
	second.Claim.ID, second.Claim.Epoch = "claim2", 2
	current := first
	type fence struct {
		claim               Claim
		poll, start, report string
		event               string
		config              Ref
	}
	var fences []fence
	api := coordFixture{
		pull: func(k string) (Pull, error) { return current, nil },
		read: func(c Claim) (Claim, error) { return c, nil },
		renew: func(_ context.Context, _ string, c Claim) (Renewal, error) {
			return Renewal{c, renewContinue}, nil
		},
		event: func(_ string, _ Claim, v Event) (Task, error) { return fixtureTask(current, "RUNNING"), nil },
		complete: func(k string, _ Claim, _ Result) (Task, error) {
			s, err := j.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			fences = append(fences, fence{*s.claim(), s.Poll.Key, s.Start.Key, k, s.Event.ID, s.Fence.Config})
			return fixtureTask(current, "SUCCEEDED"), nil
		},
	}
	rt := &claimCapturingRuntime{}
	r, err := NewRunner(api, validExecutionFixture(), rt, j,
		time.Hour, 100*time.Millisecond, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	for _, job := range []Pull{first, second} {
		current = job
		if err := r.Step(t.Context()); err != nil {
			t.Fatalf("step for claim %s: %v", job.Claim.ID, err)
		}
	}
	if len(fences) != 2 || len(rt.claims) != 2 {
		t.Fatalf("expected two independent claims: fences=%d runs=%d", len(fences), len(rt.claims))
	}
	a, b := fences[0], fences[1]
	for _, tc := range []struct {
		name       string
		x, y       string
		mustDiffer bool
	}{
		{"poll key", a.poll, b.poll, true},
		{"start key", a.start, b.start, true},
		{"report key", a.report, b.report, true},
		{"event id", a.event, b.event, true},
	} {
		if tc.mustDiffer && tc.x == tc.y {
			t.Fatalf("%s was reused across claims", tc.name)
		}
	}
	if a.claim.same(b.claim) || b.claim.ID != second.Claim.ID || b.claim.Epoch != second.Claim.Epoch {
		t.Fatal("new claim reused the original run_key fence")
	}
	if rt.claims[0].same(rt.claims[1]) {
		t.Fatal("runtime reused the original run_key")
	}
	if a.config != *first.Config || b.config != *second.Config ||
		rt.configs[0] != *first.Config || rt.configs[1] != *second.Config {
		t.Fatal("effective_config_ref was hot-reloaded or reused across claims")
	}
	s := phase(t, j, idle)
	if s.Fence != nil || s.Job != nil || s.Start != nil || s.Invocation != "" {
		t.Fatal("completed claim did not release its journal coordinates")
	}
}

func TestTaskSnapshotMatchesOriginalInput(t *testing.T) {
	job := fixtureJob(time.Now().Add(time.Hour))
	job.Input.Project = "project1"
	job.Input.Materials = []Ref{*job.Config, {"material", "v1", job.Config.Digest}}
	for _, tc := range []struct {
		name   string
		change func(*Task)
		want   bool
	}{
		{"equal", func(*Task) {}, true},
		{"missing project", func(v *Task) { v.Project = nil }, false},
		{"missing material", func(v *Task) { v.Materials = v.Materials[:1] }, false},
		{"different version", func(v *Task) { v.Materials[0].Version = "v2" }, false},
		{"reordered", func(v *Task) { v.Materials[0], v.Materials[1] = v.Materials[1], v.Materials[0] }, false},
		{"null materials", func(v *Task) { v.Materials = nil }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := fixtureTask(job, "RUNNING")
			p := job.Input.Project
			v.Project = &p
			v.Materials = append([]Ref{}, job.Input.Materials...)
			tc.change(&v)
			if v.matches(job) != tc.want {
				t.Fatalf("snapshot match: want %t", tc.want)
			}
		})
	}
}

// STARTED 与终态回执必须仍属于已领取的项目和材料集合。
func TestRunnerRejectsChangedTaskScope(t *testing.T) {
	for _, tc := range []struct {
		name     string
		terminal bool
		mutate   func(*Task)
	}{
		{"started project", false, func(v *Task) { p := "other-project"; v.Project = &p }},
		{"started materials", false, func(v *Task) { v.Materials = []Ref{*v.Config} }},
		{"terminal project", true, func(v *Task) { p := "other-project"; v.Project = &p }},
		{"terminal materials", true, func(v *Task) { v.Materials = []Ref{*v.Config} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := openFixture(t, canonicalTemp(t))
			job := fixtureJob(time.Now().Add(time.Hour))
			api := directFixture(job)
			api.event = func(string, Claim, Event) (Task, error) {
				v := fixtureTask(job, "RUNNING")
				if !tc.terminal {
					tc.mutate(&v)
				}
				return v, nil
			}
			api.complete = func(string, Claim, Result) (Task, error) {
				v := fixtureTask(job, "SUCCEEDED")
				if tc.terminal {
					tc.mutate(&v)
				}
				return v, nil
			}
			runs := 0
			rt := runtimeFixture{run: func(context.Context) (Result, error) {
				runs++
				return fixtureResult(), nil
			}}
			err := runnerFixture(t, j, api, rt).Step(t.Context())
			wantRuns := 0
			if tc.terminal {
				wantRuns = 1
			}
			if !errors.Is(err, ErrHeld) || runs != wantRuns {
				t.Fatalf("scope mismatch: error=%v runtime calls=%d want %d and held", err, runs, wantRuns)
			}
			s := phase(t, j, held)
			if c := s.claim(); c == nil || c.Task != job.Claim.Task || s.Start == nil {
				t.Fatal("original claim and command must be retained for recovery")
			}
			if tc.terminal && (s.Report == nil || s.Result == nil || s.Result.Outcome != "SUCCEEDED") {
				t.Fatal("unconfirmed completion must retain its original report")
			}
		})
	}
}

// 第二次权威读回失败时，日志必须保留第一次已持久化的租约，而不是未验证的回执。
func TestRunnerPreservesJournalOnSecondRead(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(Claim) (Claim, error)
		want   error
		phase  string
	}{
		{"unavailable", func(Claim) (Claim, error) { return Claim{}, ErrUnavailable }, ErrUnavailable, claimed},
		{"other task", func(c Claim) (Claim, error) { c.Task = "other-task"; return c, nil }, ErrHeld, held},
		{"shorter lease", func(c Claim) (Claim, error) {
			c.Expires = c.Expires.Add(-time.Minute)
			return c, nil
		}, ErrHeld, held},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := canonicalTemp(t)
			j := openFixture(t, path)
			job := fixtureJob(time.Now().UTC().Add(time.Hour))
			api := directFixture(job)
			reads := 0
			api.read = func(c Claim) (Claim, error) {
				reads++
				if reads == 2 {
					return tc.mutate(c)
				}
				return c, nil
			}
			runs := 0
			rt := runtimeFixture{run: func(context.Context) (Result, error) {
				runs++
				return fixtureResult(), nil
			}}
			err := runnerFixture(t, j, api, rt).Step(t.Context())
			if !errors.Is(err, tc.want) || runs != 0 {
				t.Fatalf("got %v, runtime calls %d; want %v and zero calls", err, runs, tc.want)
			}
			live := phase(t, j, tc.phase)
			if err := j.Close(); err != nil {
				t.Fatal(err)
			}
			// 重启后缺少内存领取输入，claimed 按不兼容恢复转 HELD，围栏坐标不变。
			disk := phase(t, openFixture(t, path), held)
			for _, state := range []State{live, disk} {
				if c := state.claim(); c == nil || !c.same(*job.Claim) ||
					!c.Expires.Equal(job.Claim.Expires) || state.Start == nil {
					t.Fatalf("journal lost original claim after rejected second read: phase=%s",
						state.Phase)
				}
			}
			if live.Start.Key != disk.Start.Key || live.Poll.Key != disk.Poll.Key {
				t.Fatal("journal command keys changed between memory and disk")
			}
		})
	}
}

// 原请求键与租约在同一进程的临时错误恢复时也必须不变，不能重领任务。
func TestRunnerReplayAfterSecondReadUnavailable(t *testing.T) {
	j := openFixture(t, canonicalTemp(t))
	job := fixtureJob(time.Now().UTC().Add(time.Hour))
	api := directFixture(job)
	reads, pulls, runs, reports := 0, 0, 0, 0
	var eventKeys []string
	api.pull = func(string) (Pull, error) { pulls++; return job, nil }
	api.read = func(c Claim) (Claim, error) {
		reads++
		if !c.same(*job.Claim) {
			t.Fatal("replay changed original claim")
		}
		if reads == 2 {
			return Claim{}, ErrUnavailable
		}
		return c, nil
	}
	api.event = func(k string, c Claim, _ Event) (Task, error) {
		if !c.same(*job.Claim) {
			t.Fatal("STARTED changed original claim")
		}
		eventKeys = append(eventKeys, k)
		return fixtureTask(job, "RUNNING"), nil
	}
	api.complete = func(_ string, c Claim, result Result) (Task, error) {
		reports++
		if !c.same(*job.Claim) || result.Outcome != "SUCCEEDED" {
			return Task{}, ErrInvalid
		}
		return fixtureTask(job, "SUCCEEDED"), nil
	}
	rt := runtimeFixture{run: func(context.Context) (Result, error) { runs++; return fixtureResult(), nil }}
	r := runnerFixture(t, j, api, rt)
	if err := r.Step(t.Context()); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	original := phase(t, j, claimed)
	if err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if s := phase(t, j, idle); s.Fence != nil || s.ExecutionRefs != nil || s.Job != nil || s.Invocation != "" {
		t.Fatal("authoritative completion did not clear the execution coordinates")
	}
	if reads != 4 || pulls != 1 || runs != 1 || reports != 1 || len(eventKeys) != 2 ||
		eventKeys[0] != original.Start.Key || eventKeys[1] != original.Start.Key {
		t.Fatalf("replay effects: reads=%d pulls=%d runs=%d reports=%d events=%d",
			reads, pulls, runs, reports, len(eventKeys))
	}
}

func TestNoRuntimeNoPull(t *testing.T) {
	j := openFixture(t, canonicalTemp(t))
	r := runnerFixture(t, j, coordFixture{}, runtimeFixture{check: ErrUnavailable})
	if err := r.Step(context.Background()); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	phase(t, j, idle)
}

// 领取身份反例在解码处失败关闭，不形成 run_key、不启动沙箱或模型出站。
func TestRejectedClaimIdentityNeverStartsExecution(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail error
	}{
		{"invalid identity fields", ErrInvalid},
		{"authority unavailable", ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := openFixture(t, canonicalTemp(t))
			runs := 0
			api := coordFixture{pull: func(string) (Pull, error) { return Pull{}, tc.fail }}
			rt := runtimeFixture{run: func(context.Context) (Result, error) {
				runs++
				return Result{}, nil
			}}
			if err := runnerFixture(t, j, api, rt).Step(t.Context()); !errors.Is(err, tc.fail) {
				t.Fatalf("rejected claim produced a different outcome: %v", err)
			}
			s := phase(t, j, polling)
			if s.Fence != nil || s.Job != nil || s.Start != nil || s.Invocation != "" ||
				s.ExecutionRefs != nil || runs != 0 {
				t.Fatalf("identity counterexample produced execution coordinates: %+v runs=%d", s, runs)
			}
		})
	}
}

func TestOriginalPollAfterLostEmptyReceipt(t *testing.T) {
	dir := canonicalTemp(t)
	j := openFixture(t, dir)
	var keys []string
	api := coordFixture{pull: func(k string) (Pull, error) {
		keys = append(keys, k)
		if len(keys) == 1 {
			return Pull{}, ErrUnavailable
		}
		return Pull{}, nil
	}}
	if err := runnerFixture(t, j, api, runtimeFixture{}).Step(context.Background()); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	phase(t, j, polling)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j = openFixture(t, dir)
	r := runnerFixture(t, j, api, runtimeFixture{})
	for i := 0; i < 2; i++ {
		if err := r.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	phase(t, j, idle)
	if len(keys) != 3 || keys[0] != keys[1] || keys[1] == keys[2] {
		t.Fatal("original empty receipt not replayed with exact key before new polling")
	}
}

func TestReplayOriginalClaimAndResultAfterLostResponses(t *testing.T) {
	dir := canonicalTemp(t)
	j := openFixture(t, dir)
	job := fixtureJob(time.Now().Add(time.Hour))
	api := directFixture(job)
	var pollKey, reportKey string
	api.pull = func(k string) (Pull, error) {
		if pollKey == "" {
			pollKey = k
			return Pull{}, ErrUnavailable
		}
		if pollKey != k {
			t.Fatal("claim key changed on replay")
		}
		return job, nil
	}
	api.complete = func(k string, c Claim, v Result) (Task, error) {
		if !c.same(*job.Claim) || v.Outcome != "SUCCEEDED" || v.Epoch != c.Epoch {
			t.Fatal("completion changed original claim or result")
		}
		if reportKey == "" {
			reportKey = k
			return Task{}, ErrUnavailable
		}
		if reportKey != k {
			t.Fatal("report key changed on replay")
		}
		return fixtureTask(job, "SUCCEEDED"), nil
	}
	anchor := fixtureAnchor(job, fixtureConfig(*job.Config), "")
	rt := runtimeFixture{run: func(context.Context) (Result, error) {
		assertJournalAnchor(t, j, executing, anchor)
		return fixtureResult(), nil
	}}
	for _, want := range []string{polling, resultPending} {
		if err := runnerFixture(t, j, api, rt).Step(context.Background()); !errors.Is(err, ErrUnavailable) {
			t.Fatal(err)
		}
		phase(t, j, want)
		if want == resultPending {
			rejectJournalAnchorChanges(t, j, resultPending, anchor)
			for _, tc := range []struct {
				name   string
				change func(*State)
			}{
				{"report key", func(s *State) { s.Report.Key = strings.Repeat("z", 24) }},
				{"replay deadline", func(s *State) { s.Report.At = s.Report.At.Add(time.Second) }},
				{"result outcome", func(s *State) { s.Result.Outcome = "CANCELLED" }},
				{"result artifacts", func(s *State) { s.Result.Artifacts = []Ref{s.Fence.Config} }},
				{"drop report while holding", func(s *State) { s.Phase, s.Report, s.Result = held, nil, nil }},
			} {
				err := j.Change(func(s *State) error { tc.change(s); return nil })
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("change %s in %s: %v, want ErrInvalid", tc.name, want, err)
				}
			}
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
		j = openFixture(t, dir)
	}
	assertJournalAnchor(t, j, resultPending, anchor)
	// 重启后没有内存领取输入，不能自造任务快照核对权威终态回执。
	api.complete = func(string, Claim, Result) (Task, error) {
		t.Fatal("restart replayed a result without the original input")
		return Task{}, ErrInvalid
	}
	err := runnerFixture(t, j, coordFixture{complete: api.complete},
		runtimeFixture{check: ErrUnavailable}).Step(context.Background())
	if !errors.Is(err, ErrHeld) {
		t.Fatalf("restart replay must fail closed: %v", err)
	}
	assertJournalAnchor(t, j, held, anchor)
	if s := phase(t, j, held); s.Job != nil || s.Report == nil || s.Result == nil {
		t.Fatal("restart rebuilt the original input or lost the unresolved report")
	}
}

func TestCancelBetweenStartedAndExecution(t *testing.T) {
	j := openFixture(t, canonicalTemp(t))
	job := fixtureJob(time.Now().Add(time.Hour))
	api := directFixture(job)
	reads, events := 0, 0
	api.read = func(c Claim) (Claim, error) {
		reads++
		if reads == 2 {
			return Claim{}, RemoteFault{409, 409001}
		}
		return c, nil
	}
	api.event = func(string, Claim, Event) (Task, error) {
		events++
		return fixtureTask(job, "RUNNING"), nil
	}
	var fault RemoteFault
	if err := runnerFixture(t, j, api, runtimeFixture{}).Step(context.Background()); !errors.As(err, &fault) || fault.HTTP != 409 {
		t.Fatal(err)
	}
	phase(t, j, claimed)
	if reads != 2 || events != 1 {
		t.Fatalf("reads %d, STARTED events %d", reads, events)
	}
}

func TestRenewReplaysExactKeyAndStopsAtLeaseBoundary(t *testing.T) {
	j := openFixture(t, canonicalTemp(t))
	job := fixtureJob(time.Now().Add(600 * time.Millisecond))
	api := directFixture(job)
	keys := make(chan string, 4)
	api.renew = func(ctx context.Context, k string, c Claim) (Renewal, error) {
		keys <- k
		if len(keys) == 1 {
			return Renewal{}, ErrUnavailable
		}
		if d, ok := ctx.Deadline(); !ok || !d.Equal(c.Expires.Add(-100*time.Millisecond)) {
			return Renewal{}, ErrInvalid
		}
		<-ctx.Done()
		return Renewal{}, ErrUnavailable
	}
	rt := runtimeFixture{run: func(ctx context.Context) (Result, error) {
		<-ctx.Done()
		return Result{}, ctx.Err()
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := runnerFixture(t, j, api, rt).Step(ctx); !errors.Is(err, ErrHeld) || ctx.Err() != nil {
		t.Fatalf("runtime should stop at the lease deadline, not the parent timeout: %v", err)
	}
	s := phase(t, j, held)
	if len(keys) != 2 || s.Renew == nil || <-keys != s.Renew.Key || <-keys != s.Renew.Key || s.Result != nil {
		t.Fatal("renewal key changed or uncertain runtime acquired a terminal result")
	}
}

func TestRenewalCancellationReportsOnlyKnownResult(t *testing.T) {
	for _, tc := range []struct {
		name, wantPhase string
		known           bool
	}{
		{"verified stop", idle, true},
		{"unconfirmed stop", held, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := openFixture(t, canonicalTemp(t))
			job := fixtureJob(time.Now().Add(time.Minute))
			api := directFixture(job)
			calls, reports := 0, 0
			api.renew = func(_ context.Context, _ string, c Claim) (Renewal, error) {
				calls++
				return Renewal{Claim: c, NextAction: renewCancel}, nil
			}
			api.complete = func(_ string, c Claim, result Result) (Task, error) {
				reports++
				if !c.Expires.Equal(job.Claim.Expires) || result.Outcome != "CANCELLED" {
					return Task{}, ErrInvalid
				}
				return fixtureTask(job, "CANCELLED"), nil
			}
			rt := runtimeFixture{run: func(ctx context.Context) (Result, error) {
				<-ctx.Done()
				if !tc.known {
					return Result{}, ctx.Err()
				}
				return Result{Epoch: 1, Outcome: "CANCELLED", Artifacts: []Ref{}}, nil
			}}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			err := runnerFixture(t, j, api, rt).Step(ctx)
			if ctx.Err() != nil || calls != 1 || (tc.known && (err != nil || reports != 1)) ||
				(!tc.known && (!errors.Is(err, ErrHeld) || reports != 0)) {
				t.Fatalf("step=%v renewals=%d reports=%d", err, calls, reports)
			}
			phase(t, j, tc.wantPhase)
		})
	}
}

// 有效执行截止取三项权威期限最早者，只扣一次偏差与收紧预算；缺任一项即失败关闭。
func TestEffectiveDeadlineUsesEarliestWithTightening(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	tightening := ClockSkewBudget + WindowTightening
	far := base.Add(time.Hour)
	for _, tc := range []struct {
		name                  string
		task, lease, delegate time.Time
		want                  time.Time
		ok                    bool
	}{
		{"任务截止最早", base, far, far, base.Add(-tightening), true},
		{"当前租约最早", far, base, far, base.Add(-tightening), true},
		{"原委托截止最早", far, far, base, base.Add(-tightening), true},
		{"三项相同", base, base, base, base.Add(-tightening), true},
		{"任务截止未知", time.Time{}, base, far, time.Time{}, false},
		{"当前租约未知", base, time.Time{}, far, time.Time{}, false},
		{"原委托截止未知", base, far, time.Time{}, time.Time{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := EffectiveDeadline(tc.task, tc.lease, tc.delegate)
			if ok != tc.ok || !got.Equal(tc.want) {
				t.Fatalf("effective deadline = %v (%t), want %v (%t)", got, ok, tc.want, tc.ok)
			}
			if tc.ok && (!got.Before(tc.task) || !got.Before(tc.lease) || !got.Before(tc.delegate)) {
				t.Fatal("tightened deadline must be strictly earlier than all authoritative deadlines")
			}
		})
	}
}

// HWCA-03：续租失败、门禁更新超窗与截止收紧一律封闭出站、不延长租约、不新建领取。
func TestRenewalGateFailuresCloseOutbound(t *testing.T) {
	for _, tc := range []struct {
		name      string
		renew     func(context.Context, Claim) (Renewal, error)
		deadlines func(Claim) ExecutionDeadlines
		wantRenew bool
	}{
		{
			name: "续租失败",
			renew: func(context.Context, Claim) (Renewal, error) {
				return Renewal{}, ErrUnavailable
			},
			wantRenew: true,
		},
		{
			name: "门禁更新超窗",
			renew: func(ctx context.Context, c Claim) (Renewal, error) {
				// 迟到回执看似有效且租约严格前进，但已越过收紧后的门禁截止。
				<-ctx.Done()
				late := c
				late.Expires = c.Expires.Add(time.Hour)
				return Renewal{Claim: late, NextAction: renewContinue}, nil
			},
			wantRenew: true,
		},
		{
			name: "截止收紧",
			renew: func(context.Context, Claim) (Renewal, error) {
				return Renewal{}, ErrInvalid
			},
			// 三项权威期限齐全时，收紧后截止已在过去，不得发起续租或业务出站。
			deadlines: func(c Claim) ExecutionDeadlines {
				return ExecutionDeadlines{Task: time.Now().Add(2 * time.Second),
					Lease: c.Expires, Delegation: time.Now().Add(time.Hour)}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := openFixture(t, canonicalTemp(t))
			job := fixtureJob(time.Now().Add(600 * time.Millisecond))
			api := directFixture(job)
			pulls, reports := 0, 0
			api.pull = func(string) (Pull, error) { pulls++; return job, nil }
			api.complete = func(string, Claim, Result) (Task, error) {
				reports++
				return fixtureTask(job, "SUCCEEDED"), nil
			}
			renews := make(chan struct{}, 16)
			api.renew = func(ctx context.Context, _ string, c Claim) (Renewal, error) {
				select {
				case renews <- struct{}{}:
				default:
				}
				return tc.renew(ctx, c)
			}
			var cause error
			rt := runtimeFixture{run: func(ctx context.Context) (Result, error) {
				<-ctx.Done()
				cause = context.Cause(ctx)
				return Result{}, ctx.Err()
			}}
			r := runnerFixture(t, j, api, rt)
			if tc.deadlines != nil {
				r.deadlines = tc.deadlines(*job.Claim)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if err := r.Step(ctx); !errors.Is(err, ErrHeld) || ctx.Err() != nil ||
				!errors.Is(cause, ErrHeld) {
				t.Fatalf("outbound was not closed by trusted stop: step=%v cause=%v", err, cause)
			}
			if got := len(renews); (got > 0) != tc.wantRenew {
				t.Fatalf("renewal calls = %d, want attempted=%t", got, tc.wantRenew)
			}
			if pulls != 1 || reports != 0 {
				t.Fatalf("new claim or result outbound: pulls=%d reports=%d", pulls, reports)
			}
			s := phase(t, j, held)
			if !s.Fence.Claim.Expires.Equal(job.Claim.Expires) || s.Result != nil {
				t.Fatal("lease was extended or an uncertain result was reported")
			}
		})
	}
}

// 同键异参 409002 保留原决定：不改报告键/报文、不新建领取、不产生第二次副作用。
func TestSameKeyDifferentParamsKeepsOriginalReport(t *testing.T) {
	j := openFixture(t, canonicalTemp(t))
	job := fixtureJob(time.Now().Add(time.Hour))
	api := directFixture(job)
	var reportKey string
	sameResult := func(v Result) bool {
		return v.Epoch == 1 && v.Outcome == "SUCCEEDED" && v.Failure == nil && len(v.Artifacts) == 0
	}
	reports, pulls, events := 0, 0, 0
	api.pull = func(string) (Pull, error) { pulls++; return job, nil }
	api.event = func(k string, c Claim, e Event) (Task, error) {
		events++
		return fixtureTask(job, "RUNNING"), nil
	}
	api.complete = func(k string, c Claim, v Result) (Task, error) {
		reports++
		if reportKey == "" {
			reportKey = k
		}
		if k != reportKey || !c.same(*job.Claim) || !sameResult(v) ||
			!keyPattern.MatchString(k) {
			t.Fatal("rejection changed the original report key or body")
		}
		return Task{}, specconst.Wrap(CodeIdempotencyConflict, RemoteFault{409, 409002})
	}
	r := runnerFixture(t, j, api, runtimeFixture{run: func(context.Context) (Result, error) {
		return fixtureResult(), nil
	}})
	for i := 1; i <= 2; i++ {
		err := r.Step(t.Context())
		code, message, ok := specconst.CodeOf(err)
		var fault RemoteFault
		if err == nil || !ok || code != CodeIdempotencyConflict || message == "" ||
			!errors.As(err, &fault) || fault.HTTP != 409 || retryable(err) {
			t.Fatalf("conflict was not surfaced as registered 409002: %v", err)
		}
		s := phase(t, j, resultPending)
		if s.Report == nil || s.Report.Key != reportKey || s.Result == nil ||
			!sameResult(*s.Result) || !s.claim().same(*job.Claim) {
			t.Fatal("original decision, report key or claim fence was dropped after rejection")
		}
		if reports != i || pulls != 1 || events != 1 {
			t.Fatalf("unexpected side effects: reports=%d pulls=%d events=%d", reports, pulls, events)
		}
	}
}

// 未确认派发的单模型调用键必须在第一次出站前落盘，重启后不再调用网关。
func TestSingleModelUnknownRetainsInvocation(t *testing.T) {
	dir := canonicalTemp(t)
	j := openFixture(t, dir)
	job := fixtureJob(time.Now().Add(time.Hour))
	api := directFixture(job)
	api.renew = func(_ context.Context, _ string, c Claim) (Renewal, error) {
		return Renewal{Claim: c, NextAction: renewContinue}, nil
	}
	f := &singleModelFixture{t: t, mode: "uncertain-dispatch"}
	var invocation string
	f.onInvoke = func(fence ModelCallFence) {
		invocation = fence.Invocation
		assertJournalAnchor(t, j, executing, fixtureAnchor(job, fixtureConfig(*job.Config), invocation))
	}
	runtime, err := NewSingleModelRuntime(f, f, f)
	if err != nil {
		t.Fatal(err)
	}
	r, err := NewRunner(api, validExecutionFixture(), runtime, j, time.Hour, time.Second, time.Minute)
	if err != nil || !errors.Is(r.Step(t.Context()), ErrHeld) {
		t.Fatal("uncertain dispatch did not hold")
	}
	if s := phase(t, j, held); invocation == "" || s.Result != nil {
		t.Fatal("unknown dispatch lost invocation or gained a result")
	}
	anchor := fixtureAnchor(job, fixtureConfig(*job.Config), invocation)
	rejectJournalAnchorChanges(t, j, held, anchor)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j = openFixture(t, dir)
	assertJournalAnchor(t, j, held, anchor)
	r, err = NewRunner(api, validExecutionFixture(), runtime, j, time.Hour, time.Second, time.Minute)
	if err != nil || !errors.Is(r.Step(t.Context()), ErrHeld) || len(f.steps) != 3 {
		t.Fatal("restart repeated dispatch")
	}
}

func TestSingleModelLostArtifactReceiptRetainsInvocation(t *testing.T) {
	dir := canonicalTemp(t)
	j := openFixture(t, dir)
	job := fixtureJob(time.Now().Add(time.Hour))
	api := directFixture(job)
	api.complete = func(string, Claim, Result) (Task, error) {
		t.Fatal("unknown artifact receipt produced a completion report")
		return Task{}, ErrInvalid
	}
	f := &singleModelFixture{t: t, mode: "lost-artifact-receipt"}
	var original ModelCallFence
	f.onInvoke = func(fence ModelCallFence) { original = fence }
	f.onCommit = func(fence ModelCallFence) {
		if fence != original || fence.Invocation == "" {
			t.Fatal("artifact submission did not use the original invocation")
		}
		assertJournalAnchor(t, j, executing, fixtureAnchor(job, fixtureConfig(*job.Config), fence.Invocation))
	}
	runtime, err := NewSingleModelRuntime(f, f, f)
	if err != nil {
		t.Fatal(err)
	}
	step := func(j *Journal) {
		t.Helper()
		r, err := NewRunner(api, validExecutionFixture(), runtime, j, time.Hour, time.Second, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Step(t.Context()); !errors.Is(err, ErrHeld) {
			t.Fatalf("lost artifact receipt: %v, want held", err)
		}
	}
	step(j)
	if original.Invocation == "" || strings.Join(f.steps, ",") != "issue,exchange,invoke,commit" {
		t.Fatalf("did not reach artifact commit exactly once: %v", f.steps)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j = openFixture(t, dir)
	step(j)
	assertJournalAnchor(t, j, held, fixtureAnchor(job, fixtureConfig(*job.Config), original.Invocation))
	if s := phase(t, j, held); s.Report != nil || s.Result != nil || strings.Join(f.steps, ",") != "issue,exchange,invoke,commit" {
		t.Fatalf("restart changed the original outcome or repeated a side effect: %v", f.steps)
	}
}

func TestProgressEmitterRejectsUnsafeEvents(t *testing.T) {
	for _, tc := range []struct {
		name       string
		change     func(*Event)
		badReceipt bool
		want       error
	}{
		{"valid", func(*Event) {}, false, nil},
		{"gap", func(e *Event) { e.Sequence++ }, false, ErrInvalid},
		{"wrong epoch", func(e *Event) { e.Epoch++ }, false, ErrInvalid},
		{"raw content", func(e *Event) { e.Summary = "private model text" }, false, ErrInvalid},
		{"terminal type", func(e *Event) { e.Type = "SUCCEEDED" }, false, ErrInvalid},
		{"bad receipt", func(*Event) {}, true, ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := fixtureJob(time.Now().Add(time.Hour))
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			keys := map[string]bool{}
			api := coordFixture{event: func(k string, _ Claim, e Event) (Task, error) {
				if !keyPattern.MatchString(k) || keys[k] || e.ID != k {
					t.Fatal("progress key missing or reused")
				}
				keys[k] = true
				v := fixtureTask(job, "RUNNING")
				v.Sequence = e.Sequence
				if tc.badReceipt {
					v.Status = "CANCELLED"
				}
				return v, nil
			}}
			p := &progressEmitter{api: api, job: job, scope: fixtureScope, sequence: 1, cancel: cancel}
			e := Event{Epoch: 1, Sequence: 2, Type: "PROGRESS", Summary: "READY: Execution prepared"}
			tc.change(&e)
			if err := p.Emit(ctx, e); !errors.Is(err, tc.want) {
				t.Fatalf("emit=%v, want=%v", err, tc.want)
			}
			if tc.want == nil {
				e.Sequence++
				if p.Emit(ctx, e) != nil || len(keys) != 2 {
					t.Fatal("distinct progress keys required")
				}
			} else if ctx.Err() == nil {
				t.Fatal("unsafe event did not cancel execution")
			}
			if err := p.finish(); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			if p.Emit(ctx, e) == nil {
				t.Fatal("accepted event after runtime completion")
			}
		})
	}
}

type journalHarnessRuntime struct {
	runtimeFixture
	profile Ref
}

func (r journalHarnessRuntime) SupportsHarnessPlan(profile Ref, version int) bool {
	return profile == r.profile && version == 1
}

func TestCrashAfterWriteAheadDoesNotLaunchAgain(t *testing.T) {
	e := fixtureExecution()
	e.Config.PreviewExpires = time.Unix(1700000000, 0).UTC() // 两个进程计算出相同的配置引用。
	e.Scope, e.Binding.Environment, e.Config.Environment = fixtureScope, fixtureScope.Environment, fixtureScope.Environment
	fixtureBridgeDigest(&e)
	anchor := fixtureAnchor(e.Job, e.Config, "")
	if dir := os.Getenv("WORKER_TEST_CRASH_DIR"); dir != "" {
		j := openFixture(t, dir)
		readback := executionFixture{
			binding: func(Claim) (ExecutionBinding, error) { return e.Binding, nil },
			config:  func(Claim, Ref) (ExecutionConfig, error) { return e.Config, nil },
		}
		rt := journalHarnessRuntime{profile: e.Config.HarnessPlan.RuntimeProfile, runtimeFixture: runtimeFixture{
			run: func(context.Context) (Result, error) {
				assertJournalAnchor(t, j, executing, anchor)
				os.Exit(31) // 模拟进程越过副作用边界后退出。
				return Result{}, ErrInvalid
			},
		}}
		r, err := NewRunner(directFixture(e.Job), readback, rt, j, time.Hour, time.Second, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		t.Fatalf("did not cross the write-ahead boundary: %v", r.Step(t.Context()))
	}
	dir := canonicalTemp(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCrashAfterWriteAheadDoesNotLaunchAgain$")
	cmd.Env = append(os.Environ(), "WORKER_TEST_CRASH_DIR="+dir)
	var exit *exec.ExitError
	if out, err := cmd.CombinedOutput(); !errors.As(err, &exit) || exit.ExitCode() != 31 {
		t.Fatalf("child did not exit at side-effect boundary: %v %s", err, out)
	}
	j := openFixture(t, dir)
	rejectJournalAnchorChanges(t, j, executing, anchor)
	if err := runnerFixture(t, j, coordFixture{}, runtimeFixture{}).Step(context.Background()); !errors.Is(err, ErrHeld) {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if s := string(raw); strings.Count(s, `"effective_runtime_config_ref"`) != 1 || strings.Contains(s, `"harness_plan"`) ||
		strings.Contains(s, `"platform_prompt_ref"`) || strings.Contains(s, `"template_vars"`) {
		t.Fatal("journal copied config or prompt data instead of only retaining execution coordinates")
	}
	// 写盘前标记之后崩溃，恢复只凭围栏与调用坐标，不含令牌、指令、响应或代码。
	for _, field := range forbiddenJournalFields {
		if strings.Contains(string(raw), field) {
			t.Fatalf("journal persisted forbidden field %s", field)
		}
	}
}

// 旧版 v1 日志可能缺少 execution_refs，但围栏仍须保留原领取坐标。
func TestLegacyJournalV1WithoutExecutionRefs(t *testing.T) {
	for _, legacyPhase := range []string{executing, held, resultPending} {
		t.Run(legacyPhase, func(t *testing.T) {
			dir := canonicalTemp(t)
			j := openFixture(t, dir)
			now := time.Now().UTC()
			job := fixtureJob(now.Add(time.Hour))
			fence := ClaimFence{Claim: *job.Claim, Config: *job.Config}
			legacy := State{Version: 1, Scope: fixtureScope, Origin: fixtureOrigin, Phase: legacyPhase,
				Fence: &fence, Invocation: strings.Repeat("i", 24),
				Poll:  &Command{Key: strings.Repeat("p", 24), At: now},
				Start: &Command{Key: strings.Repeat("s", 24), At: now},
				Event: &Event{"event1", job.Claim.Epoch, 1, "STARTED", "Harness execution starting"},
			}
			if legacyPhase == resultPending {
				result := fixtureResult()
				legacy.Report, legacy.Result = &Command{Key: strings.Repeat("r", 24), At: now}, &result
			}
			// 模拟使用旧二进制落盘，省略新增字段而绕过新写入的状态转换守卫。
			if err := j.persist(legacy); err != nil {
				t.Fatal(err)
			}
			if err := j.Close(); err != nil {
				t.Fatal(err)
			}
			j = openFixture(t, dir)
			s := phase(t, j, legacyPhase)
			if _, ok := s.ReconciliationAnchor(); ok || s.Invocation != legacy.Invocation ||
				s.ExecutionRefs != nil || s.Job != nil || s.Fence == nil ||
				!s.claim().same(*job.Claim) || s.Fence.Config != *job.Config {
				t.Fatal("legacy journal lost its original coordinates or gained unverified ones")
			}
			if err := j.Change(func(s *State) error {
				c := fixtureConfig(*job.Config)
				s.ExecutionRefs = &ExecutionRefs{Model: c.Model, LogicalModel: c.LogicalModel}
				return nil
			}); !errors.Is(err, ErrInvalid) {
				t.Fatalf("legacy coordinates were backfilled: %v", err)
			}
			// 重启后没有内存领取输入，不能凭围栏自造任务快照重放结果。
			api := coordFixture{complete: func(string, Claim, Result) (Task, error) {
				t.Fatal("legacy report replayed without the original input")
				return Task{}, ErrInvalid
			}}
			err := runnerFixture(t, j, api, runtimeFixture{check: ErrUnavailable}).Step(t.Context())
			if !errors.Is(err, ErrHeld) {
				t.Fatalf("legacy restart must fail closed: %v", err)
			}
			// 不确定执行保留原阶段供对账；待报结果转 HELD，运行时不再启动。
			want := legacyPhase
			if legacyPhase == resultPending {
				want = held
			}
			phase(t, j, want)
		})
	}
}

func TestExpiredClaimNeverStarts(t *testing.T) {
	j := openFixture(t, canonicalTemp(t))
	job := fixtureJob(time.Now().Add(-time.Minute))
	api := directFixture(job)
	api.event = nil
	if err := runnerFixture(t, j, api, runtimeFixture{}).Step(context.Background()); !errors.Is(err, ErrHeld) {
		t.Fatal(err)
	}
	phase(t, j, held)
}

// WAIT/UNKNOWN/SAFE/RECONCILING 只作任务中心恢复判断，Worker 不裁决终态或自行重试。
func TestRecoveryStatusesStayWithTaskCenter(t *testing.T) {
	for _, status := range []string{"WAIT", "UNKNOWN", "SAFE", "RECONCILING"} {
		t.Run(status, func(t *testing.T) {
			j := openFixture(t, canonicalTemp(t))
			job := fixtureJob(time.Now().Add(time.Hour))
			api := directFixture(job)
			pulls, runs, reports := 0, 0, 0
			api.pull = func(string) (Pull, error) { pulls++; return job, nil }
			api.complete = func(string, Claim, Result) (Task, error) {
				reports++
				return fixtureTask(job, status), nil
			}
			rt := runtimeFixture{run: func(context.Context) (Result, error) {
				runs++
				return fixtureResult(), nil
			}}
			r := runnerFixture(t, j, api, rt)
			if err := r.Step(t.Context()); !errors.Is(err, ErrHeld) {
				t.Fatalf("recovery status was treated as a local decision: %v", err)
			}
			s := phase(t, j, held)
			if s.Result == nil || s.Report == nil || !s.claim().same(*job.Claim) ||
				s.claim().Attempt != job.Claim.Attempt || s.Result.Failure != nil {
				t.Fatal("original intent, fence or attempt was changed by a local retry")
			}
			// HELD 不自动重启；新 claim_id/epoch 或新 attempt_id 只能由权威发起。
			if err := r.Step(t.Context()); !errors.Is(err, ErrHeld) {
				t.Fatalf("worker restarted itself after recovery status: %v", err)
			}
			if pulls != 1 || runs != 1 || reports != 1 {
				t.Fatalf("unexpected side effects: pulls=%d runs=%d reports=%d", pulls, runs, reports)
			}
		})
	}
}

// 权威不可用必须返回正式依赖错误，不启动沙箱、不伪造空列表或成功。
func TestAuthorityUnavailableReturnsFormalDependencyError(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail func(*coordFixture, *executionFixture, *runtimeFixture)
	}{
		{"领取不可用", func(a *coordFixture, _ *executionFixture, _ *runtimeFixture) {
			a.pull = func(string) (Pull, error) { return Pull{}, ErrUnavailable }
		}},
		{"现时授权读回不可用", func(a *coordFixture, _ *executionFixture, _ *runtimeFixture) {
			a.read = func(Claim) (Claim, error) { return Claim{}, ErrUnavailable }
		}},
		{"绑定读回不可用", func(_ *coordFixture, e *executionFixture, _ *runtimeFixture) {
			e.binding = func(Claim) (ExecutionBinding, error) { return ExecutionBinding{}, ErrUnavailable }
		}},
		{"配置读回不可用", func(_ *coordFixture, e *executionFixture, _ *runtimeFixture) {
			e.config = func(Claim, Ref) (ExecutionConfig, error) { return ExecutionConfig{}, ErrUnavailable }
		}},
		{"运行时预检不可用", func(_ *coordFixture, _ *executionFixture, rt *runtimeFixture) {
			rt.check = ErrUnavailable
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := openFixture(t, canonicalTemp(t))
			job := fixtureJob(time.Now().Add(time.Hour))
			api, readback, rt := directFixture(job), validExecutionFixture(), runtimeFixture{}
			tc.fail(&api, &readback, &rt)
			runs, reports := 0, 0
			rt.run = func(context.Context) (Result, error) { runs++; return fixtureResult(), nil }
			api.complete = func(string, Claim, Result) (Task, error) {
				reports++
				return fixtureTask(job, "SUCCEEDED"), nil
			}
			r, err := NewRunner(api, readback, rt, j, time.Hour, 100*time.Millisecond, 20*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			err = r.Step(t.Context())
			code, message, ok := specconst.CodeOf(err)
			if !errors.Is(err, ErrUnavailable) || !ok || code != CodeAuthorityUnavailable || message == "" {
				t.Fatalf("authority failure lost its registered dependency code: %v code=%d", err, code)
			}
			if runs != 0 || reports != 0 {
				t.Fatalf("sandbox or fabricated success ran without authority: runs=%d reports=%d", runs, reports)
			}
			if tc.name == "领取不可用" {
				s := phase(t, j, polling)
				if s.Poll == nil || s.Fence != nil || s.Job != nil {
					t.Fatal("unavailable claim was fabricated as an empty authoritative receipt")
				}
			}
		})
	}
}

// 出站超时且副作用未决：只记未知并保留原意图，不以确定失败码报告或重发新请求。
func TestUndecidedOutboundTimeoutNeverReportsFailure(t *testing.T) {
	j := openFixture(t, canonicalTemp(t))
	job := fixtureJob(time.Now().Add(time.Hour))
	api := directFixture(job)
	pulls, dispatches, reports := 0, 0, 0
	api.pull = func(string) (Pull, error) { pulls++; return job, nil }
	api.complete = func(string, Claim, Result) (Task, error) {
		reports++
		return fixtureTask(job, "FAILED"), nil
	}
	rt := runtimeFixture{run: func(context.Context) (Result, error) {
		dispatches++
		return Result{}, ErrUnavailable
	}}
	r := runnerFixture(t, j, api, rt)
	err := r.Step(t.Context())
	_, message, ok := specconst.CodeOf(err)
	// 层间错误只表示待权威恢复；报告体的 failure_code 不得出现确定失败码。
	if !errors.Is(err, ErrHeld) || !ok || message == "" {
		t.Fatalf("undecided outbound mapped to a definite failure: %v", err)
	}
	s := phase(t, j, held)
	if s.Result != nil || s.Report != nil {
		t.Fatal("definite failure intent was written for an unknown outcome")
	}
	if pulls != 1 || dispatches != 1 || reports != 0 {
		t.Fatalf("unexpected outbound: pulls=%d dispatch=%d reports=%d", pulls, dispatches, reports)
	}
	if err := r.Step(t.Context()); !errors.Is(err, ErrHeld) || dispatches != 1 || reports != 0 {
		t.Fatal("unknown outbound was resent or concluded locally")
	}
}

func TestNonAuthoritativeCompletionRetainsClaimAndReport(t *testing.T) {
	for _, status := range []string{"RECONCILING", "CANCELLED"} {
		t.Run(status, func(t *testing.T) {
			j := openFixture(t, canonicalTemp(t))
			job := fixtureJob(time.Now().Add(time.Hour))
			api := directFixture(job)
			api.complete = func(string, Claim, Result) (Task, error) { return fixtureTask(job, status), nil }
			rt := runtimeFixture{run: func(context.Context) (Result, error) { return fixtureResult(), nil }}
			if err := runnerFixture(t, j, api, rt).Step(context.Background()); !errors.Is(err, ErrHeld) {
				t.Fatal(err)
			}
			s := phase(t, j, held)
			if s.Result == nil || s.Report == nil || !s.claim().same(*job.Claim) {
				t.Fatal("unresolved original result was lost")
			}
		})
	}
}

// 非普通日志文件应立即拒绝，不能等待 FIFO 的写入方而挂住 Worker 启动。
func TestJournalRejectsSpecialFilesWithoutBlocking(t *testing.T) {
	if dir := os.Getenv("WORKER_TEST_SPECIAL_JOURNAL_DIR"); dir != "" {
		j, err := OpenJournal(dir, fixtureOrigin, fixtureScope)
		if j != nil {
			_ = j.Close()
		}
		if !errors.Is(err, ErrInvalid) {
			t.Fatalf("special journal file: %v", err)
		}
		return
	}
	for _, name := range []string{"state.json", "worker.lock"} {
		t.Run(name, func(t *testing.T) {
			dir := canonicalTemp(t)
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			if err := syscall.Mkfifo(filepath.Join(dir, name), 0600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			pattern := "-test.run=^TestJournalRejectsSpecialFilesWithoutBlocking$"
			cmd := exec.CommandContext(ctx, os.Args[0], pattern)
			cmd.Env = append(os.Environ(), "WORKER_TEST_SPECIAL_JOURNAL_DIR="+dir)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("special journal file did not fail closed: %v %v %s", ctx.Err(), err, out)
			}
		})
	}
}

// 领取输入只在进程内存传递，落盘正文不得出现指令、材料、令牌、响应或代码。
func TestJournalKeepsInputInMemoryOnly(t *testing.T) {
	dir := canonicalTemp(t)
	j := openFixture(t, dir)
	job := fixtureJob(time.Now().UTC().Add(time.Hour))
	job.Input.Instruction = "private instruction text"
	api := directFixture(job)
	api.read = func(Claim) (Claim, error) { return Claim{}, ErrUnavailable }
	rt := runtimeFixture{run: func(context.Context) (Result, error) {
		t.Fatal("runtime launched before the authoritative lease read")
		return Result{}, ErrInvalid
	}}
	if err := runnerFixture(t, j, api, rt).Step(t.Context()); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("claim admission did not stop at the lease read: %v", err)
	}
	s := phase(t, j, claimed)
	if s.Job == nil || s.Job.Input == nil || s.Job.Input.Instruction != "private instruction text" ||
		s.Fence == nil || !s.claim().same(*job.Claim) || s.Fence.Config != *job.Config {
		t.Fatal("in-memory claim input or persisted fence was lost")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range forbiddenJournalFields {
		if strings.Contains(string(raw), field) {
			t.Fatalf("journal persisted forbidden field %s", field)
		}
	}
	if strings.Contains(string(raw), "private instruction text") {
		t.Fatal("journal persisted the original instruction text")
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	// 重启后只能读到围栏，不能重建输入，也不能再次启动运行时。
	restarted := openFixture(t, dir)
	if s := phase(t, restarted, held); s.Job != nil || s.Fence == nil {
		t.Fatal("restart rebuilt the original input")
	}
	if err := runnerFixture(t, restarted, coordFixture{}, rt).Step(t.Context()); !errors.Is(err, ErrHeld) {
		t.Fatalf("restart did not fail closed: %v", err)
	}
}

// 旧版含 job 字段的 state.json 不兼容读取，统一失败关闭且不改写现场。
func TestLegacyJobFieldFailsClosed(t *testing.T) {
	dir := canonicalTemp(t)
	j := openFixture(t, dir)
	now := time.Now().UTC()
	job := fixtureJob(now.Add(time.Hour))
	state := State{Version: 1, Scope: fixtureScope, Origin: fixtureOrigin, Phase: claimed,
		Fence: &ClaimFence{Claim: *job.Claim, Config: *job.Config},
		Poll:  &Command{Key: strings.Repeat("p", 24), At: now},
		Start: &Command{Key: strings.Repeat("s", 24), At: now},
		Event: &Event{"event1", job.Claim.Epoch, 1, "STARTED", "Harness execution starting"},
	}
	valid, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(valid, &obj); err != nil {
		t.Fatal(err)
	}
	jobRaw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	obj["job"] = jobRaw
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "state.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if second, err := OpenJournal(dir, fixtureOrigin, fixtureScope); !errors.Is(err, ErrHeld) {
		if second != nil {
			_ = second.Close()
		}
		t.Fatalf("legacy job journal was accepted: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != string(raw) {
		t.Fatal("incompatible journal was rewritten instead of failing closed")
	}
}

// 任务终态、账本与成果内容不得写入 journal；合法重放仍只凭围栏与原报告键。
func TestJournalRejectsAuthorityFieldsOnReplay(t *testing.T) {
	dir := canonicalTemp(t)
	j := openFixture(t, dir)
	now := time.Now().UTC()
	job := fixtureJob(now.Add(time.Hour))
	fence := ClaimFence{Claim: *job.Claim, Config: *job.Config}
	result := fixtureResult()
	state := State{Version: 1, Scope: fixtureScope, Origin: fixtureOrigin, Phase: resultPending,
		Fence: &fence, Invocation: strings.Repeat("i", 24),
		Poll:   &Command{Key: strings.Repeat("p", 24), At: now},
		Start:  &Command{Key: strings.Repeat("s", 24), At: now},
		Event:  &Event{"event1", job.Claim.Epoch, 1, "STARTED", "Harness execution starting"},
		Report: &Command{Key: strings.Repeat("r", 24), At: now}, Result: &result,
	}
	valid, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "state.json")
	for _, field := range []string{"task_status", "ledger", "artifact_content"} {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(valid, &obj); err != nil {
			t.Fatal(err)
		}
		obj[field] = json.RawMessage(`"external authority"`)
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		if second, err := OpenJournal(dir, fixtureOrigin, fixtureScope); !errors.Is(err, ErrHeld) {
			if second != nil {
				_ = second.Close()
			}
			t.Fatalf("%s authority field was accepted: %v", field, err)
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != string(raw) {
			t.Fatal("authority field journal was rewritten instead of failing closed")
		}
	}
	if err := os.WriteFile(path, valid, 0600); err != nil {
		t.Fatal(err)
	}
	reopened := openFixture(t, dir)
	s := phase(t, reopened, resultPending)
	if s.Job != nil || s.Report.Key != state.Report.Key || s.Result.Outcome != result.Outcome ||
		!s.claim().same(*job.Claim) {
		t.Fatal("replay changed the original report or rebuilt the input")
	}
	api := coordFixture{complete: func(string, Claim, Result) (Task, error) {
		t.Fatal("replay acted as task authority without the original input")
		return Task{}, ErrInvalid
	}}
	err = runnerFixture(t, reopened, api, runtimeFixture{check: ErrUnavailable}).Step(t.Context())
	if !errors.Is(err, ErrHeld) {
		t.Fatalf("replay must fail closed: %v", err)
	}
	phase(t, reopened, held)
}

// 并发写与快照共用独占锁，逐次走临时文件 fsync、rename 与目录 sync。
func TestJournalConcurrentWritesAndDirectorySync(t *testing.T) {
	dir := canonicalTemp(t)
	j := openFixture(t, dir)
	now := time.Now().UTC()
	job := fixtureJob(now.Add(time.Hour))
	fence := ClaimFence{Claim: *job.Claim, Config: *job.Config}
	state := State{Version: 1, Scope: fixtureScope, Origin: fixtureOrigin, Phase: held,
		Fence: &fence, Invocation: strings.Repeat("i", 24),
		Poll:  &Command{Key: strings.Repeat("p", 24), At: now},
		Start: &Command{Key: strings.Repeat("s", 24), At: now},
		Event: &Event{"event1", job.Claim.Epoch, 1, "STARTED", "Harness execution starting"},
	}
	if err := j.persist(state); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j = openFixture(t, dir)
	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers*2)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- j.Change(func(*State) error { return nil })
			_, err := j.Snapshot()
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent journal access: %v", err)
		}
	}
	s := phase(t, j, held)
	if !s.claim().same(*job.Claim) || s.Invocation != state.Invocation {
		t.Fatal("concurrent writes changed the recovery coordinates")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".state-") {
			t.Fatal("atomic rename left a temporary state file")
		}
	}
	raw, err := os.ReadFile(filepath.Join(dir, "state.json"))
	var v State
	if err != nil || strict(raw, &v) != nil || !v.valid() {
		t.Fatal("concurrent writes did not leave one valid state.json")
	}
}

func TestJournalExclusiveAndIdentityBound(t *testing.T) {
	dir := canonicalTemp(t)
	j := openFixture(t, dir)
	if second, err := OpenJournal(dir, fixtureOrigin, fixtureScope); !errors.Is(err, ErrHeld) {
		if second != nil {
			_ = second.Close()
		}
		t.Fatal("second process may not open journal", err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	other := fixtureScope
	other.Worker = "other"
	if second, err := OpenJournal(dir, fixtureOrigin, other); !errors.Is(err, ErrHeld) {
		if second != nil {
			_ = second.Close()
		}
		t.Fatal("journal may not be adopted by a different worker", err)
	}
}
