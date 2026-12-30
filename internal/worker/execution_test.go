package worker

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestHarnessPlanV2GovernanceVector(t *testing.T) {
	ref := func(n string) Ref { return Ref{n, "v1", "sha256:" + strings.Repeat("a", 64)} }
	scope := Scope{Tenant: "tenant", Environment: "env", Lane: "lane"}
	binding := ExecutionBinding{Employee: "employee"}
	model, profile, system, template := ref("model"), ref("profile"), ref("system"), ref("template")
	c := ExecutionConfig{
		Ref:  Ref{"config", "v2", "sha256:3b6502e6e5eae57d343c7fe47c16e98196886df1b96825df08f33046fd627e29"},
		Base: ref("base"), Model: model, LogicalModel: "logical", Resources: []Selection{}, Dependencies: []Ref{},
		Fences: []BindingFence{{model, "bind-model", 1}}, Engine: "HARNESS", Mode: "BACKGROUND",
		Environment: "env", Lane: "lane", BindingGeneration: "generation", PreviewExpires: time.Unix(0, 0).UTC(),
		HarnessPlan: &HarnessPlan{SchemaVersion: 1, RuntimeProfile: profile, PlatformPrompt: system,
			EnterpriseTemplate: &template, TemplateVars: map[string]any{"style": "checklist", "limit": float64(3)},
			BuiltinTools: []string{}, ArtifactFences: []BindingFence{
				{profile, "bind-profile", 1}, {system, "bind-system", 1}, {template, "bind-template", 1},
			}},
	}
	if !c.HarnessPlan.valid(nil) || !c.digestMatches(scope, binding) {
		t.Fatal("rejecting known Governance digest vector")
	}
	if c.digestMatches(scope, ExecutionBinding{Employee: "other"}) {
		t.Fatal("digest accepted a different employee")
	}
	c.HarnessPlan.TemplateVars["limit"] = float64(4)
	if c.digestMatches(scope, binding) {
		t.Fatal("digest accepted changed variables")
	}
	c.HarnessPlan.SchemaVersion++
	if c.HarnessPlan.valid(nil) {
		t.Fatal("accepted unknown version")
	}
	c.HarnessPlan = nil
	if c.digestMatches(scope, binding) {
		t.Fatal("accepted removed v2 plan")
	}
}

type singleModelFixture struct {
	t        *testing.T
	mode     string
	cancel   context.CancelFunc
	steps    []string
	issueKey string
	artifact Ref
	onInvoke func(ModelCallFence)
	onCommit func(ModelCallFence)
}

func (f *singleModelFixture) Check(context.Context) error { return nil }

func (f *singleModelFixture) Issue(
	_ context.Context, cmd string, _ Execution, kind string, resources []string,
) (*TargetDelegation, error) {
	f.steps = append(f.steps, "issue")
	if kind != ModelGateway || resources != nil || !keyPattern.MatchString(cmd) {
		f.t.Fatal("unexpected issue scope")
	}
	f.issueKey = cmd
	return &TargetDelegation{}, nil
}

func (f *singleModelFixture) Exchange(
	_ context.Context, cmd string, d *TargetDelegation,
) (GatewayCredential, error) {
	f.steps = append(f.steps, "exchange")
	if cmd == f.issueKey || !keyPattern.MatchString(cmd) {
		f.t.Fatal("exchange did not receive its own command key")
	}
	if f.mode == "credential-denied" {
		return GatewayCredential{}, ErrUnavailable
	}
	return GatewayCredential{d, "credential", "fixture-token", time.Now().Add(time.Minute)}, nil
}

func (f *singleModelFixture) Invoke(
	_ context.Context, fence ModelCallFence, prompt string, _ GatewayCredential,
) (ModelCallResult, error) {
	f.steps = append(f.steps, "invoke")
	if !keyPattern.MatchString(fence.Invocation) || fence.Epoch != 1 || fence.LogicalModel != "logical-model" ||
		fence.Task != "task1" || fence.Claim != "claim1" || prompt != "fixture" {
		f.t.Fatal("unexpected gateway invocation")
	}
	if f.onInvoke != nil {
		f.onInvoke(fence)
	}
	switch f.mode {
	case "uncertain-dispatch":
		return ModelCallResult{}, ErrUnavailable
	case "wrong-epoch":
		fence.Epoch++
	case "canceled":
		f.cancel()
	}
	return ModelCallResult{Fence: fence, Text: "fixture response"}, nil
}

func (f *singleModelFixture) CommitModelResult(_ context.Context, result ModelCallResult) (Ref, error) {
	f.steps = append(f.steps, "commit")
	if result.Text != "fixture response" {
		f.t.Fatal("unexpected payload passed to artifact store")
	}
	if f.onCommit != nil {
		f.onCommit(result.Fence)
	}
	switch f.mode {
	case "invalid-artifact":
		return Ref{}, nil
	case "lost-artifact-receipt":
		return Ref{}, ErrUnavailable
	}
	return f.artifact, nil
}

func TestSingleModelRuntime(t *testing.T) {
	calls := []string{"issue", "exchange", "invoke", "commit"}
	for _, tc := range []struct {
		name  string
		steps int
		want  error
	}{
		{"success", 4, nil},
		{"missing-invocation", 0, ErrInvalid},
		{"unsupported-materials", 0, ErrInvalid},
		{"unsupported-tools", 0, ErrInvalid},
		{"inherited-dependency", 0, ErrInvalid},
		{"inherited-model-dependency", 0, ErrInvalid},
		{"credential-denied", 2, ErrUnavailable},
		{"uncertain-dispatch", 3, ErrUnavailable},
		{"wrong-epoch", 3, ErrInvalid},
		{"canceled", 3, ErrUnavailable},
		{"invalid-artifact", 4, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := fixtureJob(time.Now().Add(time.Minute))
			e := Execution{
				Scope: fixtureScope, Job: job,
				Binding: fixtureBinding(*job.Claim, *job.Config), Config: fixtureConfig(*job.Config),
				Invocation: "fixture-invocation-key",
			}
			if tc.name == "missing-invocation" {
				e.Invocation = ""
			}
			if tc.name == "unsupported-materials" {
				e.Job.Input.Materials = []Ref{*job.Config}
			}
			if tc.name == "unsupported-tools" {
				e = identityFixture()
			}
			// 基础配置继承的依赖也超出纯文本单模型试点范围，即使用户没有主动选择工具。
			if tc.name == "inherited-dependency" {
				dependency := Ref{ID: "dependency", Version: "v1", Digest: job.Config.Digest}
				e.Config.Dependencies = []Ref{dependency}
				fence := BindingFence{dependency, "dependency-binding", 1}
				e.Config.Fences = append(e.Config.Fences, fence)
			}
			if tc.name == "inherited-model-dependency" {
				e.Config.Dependencies = []Ref{e.Config.Model}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			a := Ref{ID: "artifact", Version: "v1", Digest: job.Config.Digest}
			f := &singleModelFixture{t: t, mode: tc.name, cancel: cancel, artifact: a}
			f.onInvoke = func(fence ModelCallFence) {
				if fence.Invocation != e.Invocation {
					t.Fatal("runtime replaced the persisted invocation")
				}
			}
			r, err := NewSingleModelRuntime(f, f, f)
			if err != nil || r.Check(ctx) != nil {
				t.Fatal("runtime assembly failed")
			}
			got, err := r.Run(ctx, e)
			if !errors.Is(err, tc.want) || !slices.Equal(f.steps, calls[:tc.steps]) {
				t.Fatalf("run error=%v, steps=%v", err, f.steps)
			}
			if tc.want == nil && (!got.valid() || got.Epoch != e.Binding.Epoch ||
				got.Outcome != "SUCCEEDED" || !slices.Equal(got.Artifacts, []Ref{a})) {
				t.Fatal("success did not return the committed artifact")
			}
			if tc.want != nil && (got.Outcome != "" || len(got.Artifacts) != 0) {
				t.Fatal("rejected execution produced a terminal result")
			}
		})
	}
}

// 由 Governance 隔离测试启动，实际客户端读取已领取任务，不提供数据库连接。
func TestIsolatedGovernanceExecutionRead(t *testing.T) {
	path := os.Getenv("WORKER_TEST_GOVERNANCE_READ")
	if path == "" {
		t.Skip("requires isolated Governance launcher")
	}
	var v struct {
		Origin        string
		CA, Cert, Key []byte
		Scope         Scope
		Job           Pull
		Denied        bool
	}
	raw, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(raw, &v) != nil || !v.Job.valid() || v.Job.Claim == nil {
		t.Fatal("invalid isolated task fixture")
	}
	u, err := url.Parse(v.Origin)
	if err != nil || u.Scheme != "https" || u.Hostname() != "127.0.0.1" || u.Port() == "" {
		t.Fatal("requires ephemeral loopback HTTPS")
	}
	cert, err := tls.X509KeyPair(v.Cert, v.Key)
	if err != nil {
		t.Fatal("invalid isolated client certificate")
	}
	binding, err := NewClient(v.Origin, v.CA, cert, fixtureCredential("test-task-recovery"))
	if err != nil {
		t.Fatal(err)
	}
	config, err := NewClient(v.Origin, v.CA, cert, fixtureCredential("test-runtime-read"))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewExecutionClient(binding, config)
	if err != nil {
		t.Fatal(err)
	}
	claim := *v.Job.Claim
	b, err := reader.ReadBinding(t.Context(), claim)
	if err != nil || !b.matches(v.Scope, v.Job, claim) {
		t.Fatalf("actual worker binding read: %v", err)
	}
	c, err := reader.ReadConfig(t.Context(), b.Claim, b.Config)
	if v.Denied {
		var fault RemoteFault
		if !errors.As(err, &fault) || fault.HTTP != 403 || fault.Code != 403001 {
			t.Fatalf("actual worker revoked config read: %v", err)
		}
		t.Log("actual worker revoked config read passed")
		return
	}
	if err != nil || !c.matches(v.Scope, v.Job) || !c.digestMatches(v.Scope, b) {
		t.Fatalf("actual worker locked config read: %v", err)
	}
	t.Log("actual worker locked config read passed")
}

// 用独立进程运行真实 Runner。仅模型入口通过私有临时目录交给父测试，
// 不把数据库连接、供应商凭据或测试适配器带入 Worker 程序。
func TestIsolatedGovernanceRunner(t *testing.T) {
	dir := os.Getenv("WORKER_TEST_GOVERNANCE_RUNNER")
	if dir == "" {
		t.Skip("requires isolated Governance launcher")
	}
	var v struct {
		Origin, Task  string
		CA, Cert, Key []byte
		Scope         Scope
	}
	raw, err := os.ReadFile(filepath.Join(dir, "worker.json"))
	if err != nil || json.Unmarshal(raw, &v) != nil {
		t.Fatal("invalid isolated runner fixture")
	}
	u, err := url.Parse(v.Origin)
	if err != nil || u.Scheme != "https" || u.Hostname() != "127.0.0.1" || u.Port() == "" {
		t.Fatal("requires ephemeral loopback HTTPS")
	}
	cert, err := tls.X509KeyPair(v.Cert, v.Key)
	if err != nil {
		t.Fatal(err)
	}
	client := func(audience string) *Client {
		c, err := NewClient(v.Origin, v.CA, cert, fixtureCredential(audience))
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	reader, err := NewExecutionClient(client("test-task-recovery"), client("test-runtime-read"))
	if err != nil {
		t.Fatal(err)
	}
	journal := openFixtureScope(t, v.Origin, v.Scope)
	rt := &isolatedRunnerModel{dir: dir, task: v.Task, journal: journal}
	runner, err := NewRunner(client("test-worker-runtime"), reader, rt, journal, time.Minute, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err = runner.Step(t.Context()); err != nil {
		t.Fatalf("isolated Runner step: %v", err)
	}
	state, err := journal.Snapshot()
	if err != nil || state.Phase != idle || !rt.ran {
		t.Fatalf("isolated Runner did not confirm and clear its journal: %v", err)
	}
	t.Logf("actual worker Runner claimed, persisted execution and confirmed terminal task %s", v.Task)
}

func openFixtureScope(t *testing.T, origin string, scope Scope) *Journal {
	t.Helper()
	j, err := OpenJournal(canonicalTemp(t), origin, scope)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	return j
}

type isolatedRunnerModel struct {
	dir, task string
	journal   *Journal
	ran       bool
}

func (*isolatedRunnerModel) Check(context.Context) error { return nil }

func (m *isolatedRunnerModel) Run(ctx context.Context, e Execution) (Result, error) {
	s, err := m.journal.Snapshot()
	if err != nil || m.ran || s.Phase != executing || s.Job == nil || s.Job.Claim == nil ||
		e.Job.Claim == nil || *s.Job.Claim != *e.Job.Claim || e.Job.Claim.Task != m.task {
		return Result{}, ErrInvalid
	}
	m.ran = true
	raw, err := json.Marshal(e.Job.Claim)
	if err != nil {
		return Result{}, err
	}
	pending := filepath.Join(m.dir, "claim.pending")
	if err := os.WriteFile(pending, raw, 0600); err != nil {
		return Result{}, err
	}
	if err := os.Rename(pending, filepath.Join(m.dir, "claim.json")); err != nil {
		return Result{}, err
	}
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return Result{}, ctx.Err()
		case <-tick.C:
			raw, err := os.ReadFile(filepath.Join(m.dir, "artifact.json"))
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			var ref Ref
			if err != nil || json.Unmarshal(raw, &ref) != nil {
				return Result{}, ErrInvalid
			}
			return Result{Epoch: e.Job.Claim.Epoch, Outcome: "SUCCEEDED", Artifacts: []Ref{ref}}, nil
		}
	}
}

func TestExecutionReadbackPathsAndAudience(t *testing.T) {
	job := fixtureJob(time.Now().Add(time.Hour))
	cert, roots := clientCertificate(t)
	fingerprint := func(raw []byte) string {
		digest := sha256.Sum256(raw)
		return base64.RawURLEncoding.EncodeToString(digest[:])
	}
	wantFingerprint := fingerprint(cert.Certificate[0])
	seen := make(chan string, 8)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", r.Header.Get("X-Request-ID"))
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		q := r.URL.Query()
		if r.Method != "GET" || len(r.TLS.VerifiedChains) == 0 || r.Header.Get("Idempotency-Key") != "" {
			t.Error("invalid readback transport")
		} else if fingerprint(r.TLS.VerifiedChains[0][0].Raw) != wantFingerprint {
			t.Error("presented TLS leaf did not match the reader credential binding")
		}
		var data any
		var audience string
		switch r.URL.Path {
		case "/internal/v1/tasks/task1/attempts/attempt1/execution-binding":
			audience = "task-recovery-test"
			data = fixtureBinding(*job.Claim, *job.Config)
			if len(q) != 2 || q.Get("claim_id") != "claim1" || q.Get("epoch") != "1" {
				t.Error("invalid binding query")
			}
		case "/internal/v1/runtime-configs/config/versions/v1":
			audience = "runtime-read-test"
			data = fixtureConfig(*job.Config)
			want := url.Values{"digest": {job.Config.Digest}, "phase": {"EXECUTE"}, "task_id": {"task1"}, "attempt_id": {"attempt1"}, "claim_id": {"claim1"}, "epoch": {"1"}}
			if q.Encode() != want.Encode() {
				t.Error("invalid configuration query")
			}
		default:
			t.Error("unexpected readback path")
		}
		seen <- r.Header.Get("Authorization")
		if r.Header.Get("Authorization") != "Bearer "+audience {
			w.WriteHeader(401)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 401001, "message": "unauthorized", "data": nil})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": data})
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	newAudience := func(token string) *Client {
		c, err := NewClient(server.URL, ca, cert, fixtureCredential(token))
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	binding, config := newAudience("task-recovery-test"), newAudience("runtime-read-test")
	c, err := NewExecutionClient(binding, config)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if b, err := c.ReadBinding(ctx, *job.Claim); err != nil || !b.matches(fixtureScope, job, *job.Claim) {
		t.Fatalf("binding: %v", err)
	}
	if v, err := c.ReadConfig(ctx, *job.Claim, *job.Config); err != nil || !v.matches(fixtureScope, job) || !v.PreviewExpires.Before(time.Now()) {
		t.Fatalf("config: %v", err)
	}
	bad, err := NewExecutionClient(newAudience("worker-runtime-test"), config)
	if err != nil {
		t.Fatal(err)
	}
	var fault RemoteFault
	if _, err := bad.ReadBinding(ctx, *job.Claim); !errors.As(err, &fault) || fault.Code != 401001 {
		t.Fatalf("expected explicit audience denial: %v", err)
	}
	invalid := *job.Claim
	invalid.Attempt = ".."
	if _, err := c.ReadBinding(ctx, invalid); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected local path rejection: %v", err)
	}
	var audiences []string
	issuer := executionReadIssuerFunc(func(ctx context.Context, req ExecutionReadCredentialRequest) (string, error) {
		if req.Claim != *job.Claim || req.ReaderCertificateThumbprint != wantFingerprint {
			t.Fatal("issuer did not receive the original claim and actual TLS leaf fingerprint")
		}
		if d, ok := ctx.Deadline(); !ok || d.After(job.Claim.Expires) {
			t.Fatal("issuer outlived the original claim")
		}
		audiences = append(audiences, req.Audience)
		switch req.Audience {
		case "taskRecovery":
			return "task-recovery-test", nil
		case "runtimeRead":
			return "runtime-read-test", nil
		default:
			return "", errors.New("wrong audience")
		}
	})
	scoped, err := NewScopedExecutionClient(server.URL, ca, cert, issuer)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scoped.ReadBinding(ctx, *job.Claim); err != nil {
		t.Fatalf("scoped binding: %v", err)
	}
	if _, err := scoped.ReadConfig(ctx, *job.Claim, *job.Config); err != nil {
		t.Fatalf("scoped configuration: %v", err)
	}
	if !slices.Equal(audiences, []string{"taskRecovery", "runtimeRead"}) {
		t.Fatalf("wrong credential audiences: %v", audiences)
	}
	expired := *job.Claim
	expired.Expires = time.Now().Add(-time.Minute)
	if _, err := scoped.ReadBinding(ctx, expired); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("expired claim requested credentials or reached transport: %v", err)
	}
	denied, err := NewScopedExecutionClient(server.URL, ca, cert, executionReadIssuerFunc(func(context.Context, ExecutionReadCredentialRequest) (string, error) {
		return "", errors.New("issuer unavailable")
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := denied.ReadBinding(ctx, *job.Claim); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("credential authority failure was not closed: %v", err)
	}
	close(seen)
	var credentials []string
	for s := range seen {
		credentials = append(credentials, s)
	}
	if !slices.Equal(credentials, []string{"Bearer task-recovery-test", "Bearer runtime-read-test", "Bearer worker-runtime-test", "Bearer task-recovery-test", "Bearer runtime-read-test"}) {
		t.Fatalf("unexpected auth flow: %v", credentials)
	}
}

type executionReadIssuerFunc func(context.Context, ExecutionReadCredentialRequest) (string, error)

func (f executionReadIssuerFunc) ExecutionReadBearer(ctx context.Context, req ExecutionReadCredentialRequest) (string, error) {
	return f(ctx, req)
}

type fixtureCredential string

func (v fixtureCredential) Bearer(context.Context) (string, error) { return string(v), nil }

func TestReadbackMismatchBlocksLaunch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		binding func(*ExecutionBinding)
		config  func(*ExecutionConfig)
	}{
		{name: "other-worker", binding: func(b *ExecutionBinding) { b.Worker = "another" }},
		{name: "other-tenant", binding: func(b *ExecutionBinding) { b.Tenant = "another" }},
		{name: "other-epoch", binding: func(b *ExecutionBinding) { b.Epoch++ }},
		{name: "stale-expiry", binding: func(b *ExecutionBinding) { b.Expires = b.Expires.Add(-time.Second) }},
		{name: "other-digest", config: func(c *ExecutionConfig) { c.Ref.Digest = c.Model.Digest[:len(c.Model.Digest)-1] + "b" }},
		{name: "other-environment", config: func(c *ExecutionConfig) { c.Environment = "another" }},
		{name: "missing-fence", config: func(c *ExecutionConfig) { c.Fences = nil }},
		{name: "expanded-tools", config: func(c *ExecutionConfig) { c.Resources[0].Tools = append(c.Resources[0].Tools, "write") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := openFixture(t, canonicalTemp(t))
			job := fixtureJob(time.Now().Add(time.Hour))
			resource := *job.Config
			resource.ID = "mcp1"
			job.Input.Resources = []Selection{{"MCP", resource, []string{"read"}}}
			read := executionFixture{
				binding: func(c Claim) (ExecutionBinding, error) {
					b := fixtureBinding(c, *job.Config)
					if tc.binding != nil {
						tc.binding(&b)
					}
					return b, nil
				},
				config: func(_ Claim, ref Ref) (ExecutionConfig, error) {
					if tc.binding != nil {
						t.Fatal("configuration requested after binding rejection")
					}
					c := fixtureConfig(ref)
					c.Fences = append(c.Fences, BindingFence{resource, "mcp-binding", 1})
					c.Resources = []Selection{{"MCP", resource, []string{"read"}}}
					tc.config(&c)
					return c, nil
				},
			}
			r, err := NewRunner(directFixture(job), read, runtimeFixture{}, j, time.Hour, time.Millisecond, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if err = r.Step(context.Background()); !errors.Is(err, ErrHeld) {
				t.Fatal(err)
			}
			phase(t, j, held)
		})
	}
}

func TestReadbackRetryKeepsOriginalStartAndPassesLockedSnapshot(t *testing.T) {
	j := openFixture(t, canonicalTemp(t))
	job := fixtureJob(time.Now().Add(time.Hour))
	api := directFixture(job)
	var startKey string
	var startEvent Event
	var starts, reads, runs int
	api.event = func(k string, _ Claim, v Event) (Task, error) {
		starts++
		if starts == 1 {
			startKey, startEvent = k, v
		} else if k != startKey || v != startEvent {
			t.Fatal("STARTED command changed")
		}
		return fixtureTask(job, "RUNNING"), nil
	}
	api.complete = func(string, Claim, Result) (Task, error) { return fixtureTask(job, "SUCCEEDED"), nil }
	read := validExecutionFixture()
	read.config = func(_ Claim, ref Ref) (ExecutionConfig, error) {
		reads++
		if reads == 1 {
			return ExecutionConfig{}, RemoteFault{503, 503002}
		}
		return fixtureConfig(ref), nil
	}
	rt := executionRuntimeFixture{run: func(e Execution) (Result, error) {
		runs++
		phase(t, j, executing)
		if e.Binding.Config != *job.Config || e.Config.Ref != *job.Config || e.Binding.Worker != fixtureScope.Worker || !e.Config.PreviewExpires.Before(time.Now()) {
			t.Fatal("locked execution not supplied to runtime")
		}
		return fixtureResult(), nil
	}}
	r, err := NewRunner(api, read, rt, j, time.Hour, time.Millisecond, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Step(context.Background()); !retryable(err) {
		t.Fatalf("expected readback retry, got %v", err)
	}
	phase(t, j, claimed)
	if err = r.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	phase(t, j, idle)
	if starts != 2 || reads != 2 || runs != 1 {
		t.Fatalf("starts=%d reads=%d runs=%d", starts, reads, runs)
	}
}

type executionRuntimeFixture struct {
	run func(Execution) (Result, error)
}

func (r executionRuntimeFixture) Check(context.Context) error                        { return nil }
func (r executionRuntimeFixture) Run(_ context.Context, e Execution) (Result, error) { return r.run(e) }
