package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
	"github.com/dashu-ai-lab/dashu-harness-worker/internal/worker"
)

// 组合根默认注入仓内受管窄端口实现；缺配置时拒绝启动而不回落演示模式。
// 默认二进制不会改用直连模型的客户端，也不注入内存 fixture。
var deploymentRuntime runtimeAssembler = assembleGovernedRuntime

func main() { os.Exit(entry(os.Args[1:], os.Getenv, os.Stdout, os.Stderr)) }

type runtimeAssembler func(context.Context, worker.Scope, func(string) string) (runtimeDependencies, error)

type runtimeDependencies struct {
	reader                      worker.ExecutionReader
	runtime                     worker.Runtime
	replay, margin, renew, poll time.Duration
}

type coordinationConfig struct {
	scope           worker.Scope
	client          *worker.Client
	origin, journal string
	readyAddr       string
}

func entry(args []string, env func(string) string, out, errOut io.Writer) int {
	return entryWithRuntime(args, env, out, errOut, deploymentRuntime)
}

// 命令入口与部署装配分离，测试可走相同的配置加载、信号退出和常驻循环。
func entryWithRuntime(args []string, env func(string) string, out, errOut io.Writer, assemble runtimeAssembler) int {
	if len(args) == 0 || (len(args) == 1 && args[0] == "run") {
		if assemble == nil {
			printFault(errOut, specconst.Fail(specconst.CodeManagedConfigError, "受管执行适配器未装配", nil))
			return 1
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := runWorker(ctx, env, assemble); err != nil {
			printFault(errOut, err)
			return 1
		}
		return 0
	}
	if len(args) == 1 && args[0] == "check-config" {
		if err := checkConfig(env); err != nil {
			printFault(errOut, err)
			return 1
		}
		fmt.Fprintln(out, "coordination configuration readable; runtime and network not checked")
		return 0
	}
	if len(args) == 1 && args[0] == "check-assembly" {
		if err := checkAssembly(context.Background(), env); err != nil {
			printFault(errOut, err)
			return 1
		}
		fmt.Fprintln(out, "assembly configuration valid; journal and network not checked")
		return 0
	}
	fmt.Fprintln(errOut, "usage: harness-worker [run|check-config|check-assembly]")
	return 2
}

// printFault 只做取码映射，层间错误已携带登记码与可安全展示描述，不猜码。
func printFault(errOut io.Writer, err error) {
	code, message, _ := specconst.CodeOf(err)
	fmt.Fprintf(errOut, "harness-worker: code=%d message=%s\n", code, message)
}

func checkConfig(env func(string) string) error {
	if _, err := loadCoordination(env); err != nil {
		return specconst.Wrap(specconst.CodeInternalError, err)
	}
	return nil
}

func runWorker(ctx context.Context, env func(string) string, assemble runtimeAssembler) error {
	cfg, err := loadCoordination(env)
	if err != nil {
		return err
	}
	deps, err := assemble(ctx, cfg.scope, env)
	if err != nil {
		return specconst.Wrap(specconst.CodeInternalError, err)
	}
	return runConfiguredWorker(ctx, cfg, deps)
}

func runConfiguredWorker(ctx context.Context, cfg coordinationConfig, deps runtimeDependencies) error {
	if cfg.client == nil || deps.reader == nil || deps.runtime == nil || deps.poll <= 0 ||
		deps.renew != worker.RenewInterval || deps.margin <= deps.renew ||
		deps.replay <= deps.margin || deps.replay > worker.ClaimWindow ||
		deps.margin < worker.ClockSkewBudget+worker.WindowTightening {
		return specconst.Fail(specconst.CodeInternalError,
			"governed runtime dependencies or timing are invalid", nil)
	}
	// 探测时不领取任务，也不打开持久化日志。
	// 不输出适配器错误，因为其中可能含有远端响应或凭据细节。
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := deps.runtime.Check(probe); err != nil || probe.Err() != nil {
		cause := err
		if cause == nil {
			cause = probe.Err()
		}
		return specconst.Wrap(specconst.CodeAuthorizationDown, cause)
	}
	journal, err := worker.OpenJournal(cfg.journal, cfg.origin, cfg.scope)
	if err != nil {
		return specconst.Wrap(specconst.CodeInternalError, err)
	}
	defer journal.Close()
	runner, err := worker.NewRunner(
		cfg.client, deps.reader, deps.runtime, journal, deps.replay, deps.margin, deps.renew,
	)
	if err != nil {
		return specconst.Wrap(specconst.CodeInternalError, err)
	}
	return runLoop(ctx, cfg.readyAddr, deps.poll, runner)
}

type observedLoop interface {
	LoopObserved(context.Context, time.Duration, func(error)) error
}

// 探针只读最近一次协调迭代的状态，不另行读取任务或触发领取。
// 首次迭代未完成或后续迭代失败时返回 503；进程退出同时关闭监听。
func runLoop(ctx context.Context, addr string, poll time.Duration, runner observedLoop) error {
	var ready atomic.Bool
	loop := func(ctx context.Context) error {
		if err := runner.LoopObserved(ctx, poll, func(err error) { ready.Store(err == nil) }); err != nil {
			return specconst.Wrap(specconst.CodeInternalError, err)
		}
		return nil
	}
	if addr == "" {
		return loop(ctx)
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return specconst.Wrap(specconst.CodeInternalError, err)
	}
	return serveReadyLoop(ctx, listener, &ready, loop)
}

// 健康端口只暴露固定状态码；监听异常会终止本进程的领取循环。
// 使用独立上下文将停机和探测生命周期绑定，不把停机变成业务取消。
func serveReadyLoop(ctx context.Context, listener net.Listener, ready *atomic.Bool,
	loop func(context.Context) error,
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if ctx.Err() != nil || !ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second,
		WriteTimeout: 2 * time.Second, IdleTimeout: 5 * time.Second, MaxHeaderBytes: 4096}
	served := make(chan error, 1)
	go func() {
		served <- srv.Serve(listener)
		cancel()
	}()
	loopErr := loop(ctx)
	cancel()
	_ = srv.Close()
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return specconst.Wrap(specconst.CodeInternalError, err)
	}
	return loopErr
}

func loadCoordination(env func(string) string) (coordinationConfig, error) {
	scope := worker.Scope{
		Tenant: env("HARNESS_WORKER_TENANT"), Environment: env("HARNESS_WORKER_ENVIRONMENT"),
		Lane: env("HARNESS_WORKER_LANE"), Worker: env("HARNESS_WORKER_ID"),
	}
	if !scope.Valid() {
		return coordinationConfig{}, specconst.Fail(specconst.CodeInternalError, "invalid worker scope", nil)
	}
	ca, certPath := env("HARNESS_WORKER_CA_FILE"), env("HARNESS_WORKER_CERT_FILE")
	keyPath, token := env("HARNESS_WORKER_KEY_FILE"), env("HARNESS_WORKER_TOKEN_FILE")
	journal, origin := env("HARNESS_WORKER_JOURNAL_DIR"), env("HARNESS_WORKER_COORDINATION_ORIGIN")
	for _, p := range []string{ca, certPath, keyPath, token, journal} {
		if !filepath.IsAbs(p) || filepath.Clean(p) != p {
			return coordinationConfig{}, specconst.Fail(specconst.CodeInternalError,
				"credential and journal paths must be absolute and clean", nil)
		}
	}
	k, err := os.Stat(keyPath)
	if err != nil || !k.Mode().IsRegular() || k.Mode().Perm()&0077 != 0 {
		return coordinationConfig{}, specconst.Wrap(specconst.CodeInternalError, err)
	}
	roots, err := os.ReadFile(ca)
	if err != nil {
		return coordinationConfig{}, specconst.Wrap(specconst.CodeInternalError, err)
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return coordinationConfig{}, specconst.Wrap(specconst.CodeInternalError, err)
	}
	credentials := worker.TokenFile(token)
	client, err := worker.NewClient(origin, roots, cert, credentials)
	if err != nil {
		return coordinationConfig{}, specconst.Wrap(specconst.CodeInternalError, err)
	}
	if _, err := credentials.Bearer(context.Background()); err != nil {
		return coordinationConfig{}, specconst.Wrap(specconst.CodeInternalError, err)
	}
	readyAddr := env("HARNESS_WORKER_READY_ADDR")
	if readyAddr != "" && !validReadyAddr(readyAddr) {
		return coordinationConfig{}, specconst.Fail(specconst.CodeInternalError,
			"worker readiness requires an explicit IP and non-privileged port", nil)
	}
	return coordinationConfig{scope: scope, client: client, origin: origin, journal: journal, readyAddr: readyAddr}, nil
}

// 不接受通配绑定；本机启动器进一步限制为 127.0.0.1。
func validReadyAddr(value string) bool {
	addr, err := netip.ParseAddrPort(value)
	if err != nil || addr.Port() < 1024 {
		return false
	}
	return addr.Addr().IsLoopback() || addr.Addr().IsGlobalUnicast()
}
