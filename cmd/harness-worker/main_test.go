package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
	"github.com/dashu-ai-lab/dashu-harness-worker/internal/worker"
)

type preflightRuntime struct{ calls int }

func (p *preflightRuntime) Check(context.Context) error {
	p.calls++
	return errors.New("fixture remote detail")
}

func (*preflightRuntime) Run(context.Context, worker.Execution) (worker.Result, error) {
	panic("execution is not allowed on startup rejection")
}

func TestRuntimeRejectionLeavesJournalUntouched(t *testing.T) {
	for _, tc := range []struct {
		name      string
		reader    *worker.ExecutionClient
		wantCalls int
	}{
		{"missing-reader", nil, 0},
		{"failed-preflight", new(worker.ExecutionClient), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			journal := filepath.Join(t.TempDir(), "journal")
			cfg := coordinationConfig{client: new(worker.Client), journal: journal}
			runtime := &preflightRuntime{}
			deps := runtimeDependencies{runtime: runtime, poll: time.Second, renew: worker.RenewInterval,
				margin: 12 * time.Second, replay: time.Minute}
			if tc.reader != nil {
				deps.reader = tc.reader
			}
			err := runConfiguredWorker(t.Context(), cfg, deps)
			if err == nil || runtime.calls != tc.wantCalls ||
				strings.Contains(err.Error(), "fixture remote detail") {
				t.Fatalf("unexpected preflight result: error=%v, calls=%d", err, runtime.calls)
			}
			if _, err := os.Stat(journal); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("journal unexpectedly touched: %v", err)
			}
		})
	}
}

// 内部层间错误必须携带已登记码与可安全展示描述，传输层只做取码映射。
func TestInternalErrorsCarryRegisteredCodes(t *testing.T) {
	noEnv := func(string) string { return "" }
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"协调配置", func() error { return checkConfig(noEnv) }},
		{"组合根加载", func() error { _, err := Load(noEnv); return err }},
		{"装配路径", func() error { _, err := loadAssemblyPaths(noEnv); return err }},
		{"执行读回装配", func() error {
			_, err := assembleExecutionReader(noEnv, governedReadCredentialSource{})
			return err
		}},
		{"运行时预检", func() error {
			return runConfiguredWorker(t.Context(), coordinationConfig{client: new(worker.Client)},
				runtimeDependencies{runtime: &preflightRuntime{}, poll: time.Second, renew: worker.RenewInterval,
					margin: 12 * time.Second, replay: time.Minute})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			code, message, ok := specconst.CodeOf(err)
			if err == nil || !ok || message == "" {
				t.Fatalf("内部错误缺少登记码或描述：%v", err)
			}
			if _, registered := specconst.RegisteredCodes()[code]; !registered {
				t.Fatalf("内部错误使用了未登记编号：%d", code)
			}
			var coded *specconst.CodedError
			if !errors.As(err, &coded) || coded.Status() != specconst.StatusOf(code) {
				t.Fatalf("层间错误未使用带码载体：%v", err)
			}
		})
	}
}

func TestDefaultAndExplicitRunFailClosed(t *testing.T) {
	for _, args := range [][]string{nil, {"run"}} {
		var stderr bytes.Buffer
		// 无环境时组合根读取配置后立即失败关闭，仍不得启动领取循环。
		noEnv := func(string) string { return "" }
		code := entry(args, noEnv, io.Discard, &stderr)
		if code != 1 || !strings.Contains(stderr.String(), "code=500001") ||
			!strings.Contains(stderr.String(), "invalid worker scope") {
			t.Fatalf("expected fail-closed startup with code and description, got exit %d: %s", code, &stderr)
		}
	}
}

// 结构化诊断行只带登记码与安全描述，原因链可用于诊断但不进入输出或日志。
func TestStructuredDiagnosticLineNeverCarriesSensitiveText(t *testing.T) {
	sensitive := []string{
		"Trusted platform system instruction", "tool/result raw body", "internal reasoning chain",
		"DEEPSEEK_API_KEY=secret-value", "traceparent: 00-0123456789abcdef",
		"Bearer sk-live-token", "vendor raw response",
	}
	cause := errors.New(strings.Join(sensitive, " | "))
	err := specconst.Wrap(specconst.CodeAuthorizationDown, cause)
	var stderr bytes.Buffer
	printFault(&stderr, err)
	code, message, ok := specconst.CodeOf(err)
	if !ok || code != specconst.CodeAuthorizationDown {
		t.Fatalf("诊断行未使用登记码: code=%d ok=%v", code, ok)
	}
	if !strings.Contains(stderr.String(), fmt.Sprintf("code=%d message=%s", code, message)) {
		t.Fatalf("诊断行缺少码与安全描述: %s", &stderr)
	}
	for _, text := range sensitive {
		if strings.Contains(stderr.String(), text) {
			t.Fatalf("敏感原文进入结构化日志: %s", text)
		}
	}
	if !errors.Is(err, cause) {
		t.Fatal("原因链丢失，无法做离线诊断")
	}
}

type commandFixture struct {
	Origin, Task  string
	CA, Cert, Key []byte
	Scope         worker.Scope
}

func TestIsolatedGovernanceRunCommand(t *testing.T) {
	dir := os.Getenv("WORKER_TEST_GOVERNANCE_RUNNER")
	if dir == "" {
		t.Skip("requires isolated Governance launcher")
	}
	dir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	v, env := loadCommandFixture(t, dir)
	rt := &commandModel{dir: dir, task: v.Task}
	var stderr bytes.Buffer
	if code := entryWithRuntime([]string{"run"}, env, io.Discard, &stderr, commandAssembler(rt)); code != 0 {
		t.Fatalf("run exit=%d: %s", code, &stderr)
	}
	j, err := worker.OpenJournal(env("HARNESS_WORKER_JOURNAL_DIR"), v.Origin, v.Scope)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	s, err := j.Snapshot()
	if err != nil || s.Phase != "IDLE" || !rt.ran || !rt.stopped {
		t.Fatalf("command did not complete and release the journal: %v", err)
	}
	t.Logf("actual worker run command completed and stopped: task=%s", v.Task)
}

func loadCommandFixture(t *testing.T, dir string) (commandFixture, func(string) string) {
	t.Helper()
	var v commandFixture
	raw, err := os.ReadFile(filepath.Join(dir, "worker.json"))
	if err != nil || json.Unmarshal(raw, &v) != nil {
		t.Fatal("invalid command fixture")
	}
	u, err := url.Parse(v.Origin)
	if err != nil || u.Scheme != "https" || u.Hostname() != "127.0.0.1" || u.Port() == "" {
		t.Fatal("requires ephemeral loopback HTTPS")
	}
	settings := map[string]string{
		"HARNESS_WORKER_TENANT": v.Scope.Tenant, "HARNESS_WORKER_ENVIRONMENT": v.Scope.Environment,
		"HARNESS_WORKER_LANE": v.Scope.Lane, "HARNESS_WORKER_ID": v.Scope.Worker,
		"HARNESS_WORKER_COORDINATION_ORIGIN": v.Origin, "HARNESS_WORKER_JOURNAL_DIR": filepath.Join(dir, "journal"),
	}
	for name, data := range map[string][]byte{
		"CA": v.CA, "CERT": v.Cert, "KEY": v.Key, "TOKEN": []byte("test-worker-runtime"),
		"RECOVERY": []byte("test-task-recovery"), "RUNTIME_READ": []byte("test-runtime-read"),
	} {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		settings["HARNESS_WORKER_"+name+"_FILE"] = path
	}
	return v, func(name string) string { return settings[name] }
}

func commandAssembler(rt worker.Runtime) runtimeAssembler {
	return func(_ context.Context, _ worker.Scope, env func(string) string) (runtimeDependencies, error) {
		ca, err := os.ReadFile(env("HARNESS_WORKER_CA_FILE"))
		if err != nil {
			return runtimeDependencies{}, err
		}
		cert, err := tls.LoadX509KeyPair(env("HARNESS_WORKER_CERT_FILE"), env("HARNESS_WORKER_KEY_FILE"))
		if err != nil {
			return runtimeDependencies{}, err
		}
		origin := env("HARNESS_WORKER_COORDINATION_ORIGIN")
		binding, err := worker.NewClient(origin, ca, cert, worker.TokenFile(env("HARNESS_WORKER_RECOVERY_FILE")))
		if err != nil {
			return runtimeDependencies{}, err
		}
		config, err := worker.NewClient(origin, ca, cert, worker.TokenFile(env("HARNESS_WORKER_RUNTIME_READ_FILE")))
		if err != nil {
			return runtimeDependencies{}, err
		}
		reader, err := worker.NewExecutionClient(binding, config)
		return runtimeDependencies{reader, rt, worker.ClaimWindow, 12 * time.Second,
			worker.RenewInterval, 25 * time.Millisecond}, err
	}
}

type commandModel struct {
	dir, task    string
	ran, stopped bool
}

func (m *commandModel) Check(ctx context.Context) error {
	if !m.ran {
		return nil
	}
	// 下一次迭代表示终态已获确认；此时发送真实退出信号，不再领取第二个任务。
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		return err
	}
	<-ctx.Done()
	m.stopped = true
	return ctx.Err()
}

func (m *commandModel) Run(ctx context.Context, e worker.Execution) (worker.Result, error) {
	claim := e.Job.Claim
	if m.ran || claim == nil || claim.Task != m.task {
		return worker.Result{}, worker.ErrInvalid
	}
	m.ran = true
	raw, err := json.Marshal(claim)
	if err != nil {
		return worker.Result{}, err
	}
	pending := filepath.Join(m.dir, "claim.pending")
	if err := os.WriteFile(pending, raw, 0600); err != nil {
		return worker.Result{}, err
	}
	if err := os.Rename(pending, filepath.Join(m.dir, "claim.json")); err != nil {
		return worker.Result{}, err
	}
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return worker.Result{}, ctx.Err()
		case <-tick.C:
			text, err := os.ReadFile(filepath.Join(m.dir, "model-response.txt"))
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil || len(text) == 0 {
				return worker.Result{}, worker.ErrInvalid
			}
			if err := os.WriteFile(filepath.Join(m.dir, "committed-result.txt"), text, 0600); err != nil {
				return worker.Result{}, err
			}
			ref := worker.Ref{ID: "fixture-model-result", Version: "v1",
				Digest: fmt.Sprintf("sha256:%x", sha256.Sum256(text))}
			return worker.Result{Epoch: claim.Epoch, Outcome: "SUCCEEDED", Artifacts: []worker.Ref{ref}}, nil
		}
	}
}

func TestReadinessReflectsObservedState(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var ready atomic.Bool
	done := make(chan error, 1)
	go func() {
		done <- serveReadyLoop(ctx, listener, &ready, func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("readiness server did not stop")
		}
	})
	url := "http://" + listener.Addr().String() + "/readyz"
	client := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for _, tc := range []struct {
		name string
		ok   bool
		want int
	}{
		{"before-first-iteration", false, 503}, {"success", true, 204}, {"coordination-failure", false, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ready.Store(tc.ok)
			r, err := client.Get(url)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Body.Close()
			if r.StatusCode != tc.want || r.Header.Get("Cache-Control") != "no-store" {
				t.Fatalf("status = %d, want %d with no-store", r.StatusCode, tc.want)
			}
		})
	}
}

func TestValidReadyAddr(t *testing.T) {
	for _, tc := range []struct {
		addr string
		ok   bool
	}{
		{"127.0.0.1:28802", true}, {"10.0.0.2:28802", true}, {"[::1]:28802", true},
		{"0.0.0.0:28802", false}, {"[::]:28802", false}, {"localhost:28802", false}, {"127.0.0.1:0", false},
	} {
		t.Run(tc.addr, func(t *testing.T) {
			if got := validReadyAddr(tc.addr); got != tc.ok {
				t.Fatalf("got %v, want %v", got, tc.ok)
			}
		})
	}
}

func TestMissingConfigurationFailsOffline(t *testing.T) {
	var stderr bytes.Buffer
	code := entry([]string{"check-config"}, func(string) string { return "" }, io.Discard, &stderr)
	if code != 1 || !strings.Contains(stderr.String(), "invalid worker scope") {
		t.Fatalf("missing configuration unexpectedly accepted: %d %s", code, &stderr)
	}
}
