package main

// 本文件核对组合根 Load/Validate/assemble 三段与两个检查分面。
// 表驱动覆盖 CA、证书、私钥、令牌与 journal 缺项，断言错误码与描述同在。
// 正常配置下只做离线装配检查，不打开 journal、不发起网络请求。

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/worker"
)

// completeEnv 在装配夹具之上补齐协调作用域、令牌文件与 journal 路径。
func completeEnv(t *testing.T) func(string) string {
	t.Helper()
	env := writeAssemblyFixture(t)
	dir := filepath.Dir(env(envBridgeNode))
	token := filepath.Join(dir, "coordination.token")
	if err := os.WriteFile(token, []byte("test-coordination-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	settings := map[string]string{
		"HARNESS_WORKER_TENANT":      "tenant",
		"HARNESS_WORKER_ENVIRONMENT": "test",
		"HARNESS_WORKER_LANE":        "lane",
		"HARNESS_WORKER_ID":          "worker-1",
		"HARNESS_WORKER_TOKEN_FILE":  token,
		"HARNESS_WORKER_JOURNAL_DIR": filepath.Join(dir, "journal"),
	}
	return func(name string) string {
		if v, ok := settings[name]; ok {
			return v
		}
		return env(name)
	}
}

// TestMissingRequiredConfigurationFailsWithCode 核对缺项启动拒绝与错误码描述。
func TestMissingRequiredConfigurationFailsWithCode(t *testing.T) {
	base := completeEnv(t)
	for _, tc := range []struct{ name, key string }{
		{"missing CA", "HARNESS_WORKER_CA_FILE"},
		{"missing certificate", "HARNESS_WORKER_CERT_FILE"},
		{"missing private key", "HARNESS_WORKER_KEY_FILE"},
		{"missing token", "HARNESS_WORKER_TOKEN_FILE"},
		{"missing journal", "HARNESS_WORKER_JOURNAL_DIR"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// 缺项环境仍返回其余配置，确保失败由该缺项触发。
			env := func(name string) string {
				if name == tc.key {
					return ""
				}
				return base(name)
			}
			err := checkConfig(env)
			var fault *worker.Fault
			if !errors.As(err, &fault) || fault.Code != worker.CodeInternalFault || fault.Message == "" {
				t.Fatalf("缺少错误码或描述：%v", err)
			}
			var stderr bytes.Buffer
			if code := entry([]string{"check-config"}, env, io.Discard, &stderr); code != 1 ||
				!strings.Contains(stderr.String(), "code=500001") {
				t.Fatalf("检查分面未拒绝缺项：exit=%d %s", code, &stderr)
			}
		})
	}
}

// TestCompositionRootAssemblyFace 核对正常配置的加载、校验与装配分面。
func TestCompositionRootAssemblyFace(t *testing.T) {
	env := completeEnv(t)
	cfg, err := Load(env)
	if err != nil {
		t.Fatalf("组合根加载失败：%v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("组合根校验失败：%v", err)
	}
	deps, err := cfg.assemble(t.Context(), env)
	if err != nil || deps.reader == nil || deps.runtime == nil {
		t.Fatalf("组合根装配失败：%v %+v", err, deps)
	}
	if err := checkAssembly(t.Context(), env); err != nil {
		t.Fatalf("装配检查分面失败：%v", err)
	}
	var stdout, stderr bytes.Buffer
	if code := entry([]string{"check-assembly"}, env, &stdout, &stderr); code != 0 ||
		!strings.Contains(stdout.String(), "assembly configuration valid") {
		t.Fatalf("装配检查命令失败：exit=%d %s %s", code, &stdout, &stderr)
	}
}

// 部署装配必须显式匹配冻结时间档，不得把隔离窗口或候选时间窗提级为契约口径。
func TestCompositionRootRejectsFrozenTimingDrift(t *testing.T) {
	base := completeEnv(t)
	cfg, err := Load(base)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.paths.renew != worker.RenewInterval || cfg.paths.replay != worker.ClaimWindow ||
		cfg.paths.margin < worker.ClockSkewBudget+worker.WindowTightening {
		t.Fatalf("deployment timing does not match frozen grades: %+v", cfg.paths)
	}
	for _, tc := range []struct{ name, key, value string }{
		{"续租窗口漂移", envRenewWindow, "9s"},
		{"领取窗口超界", envReplayWindow, "61s"},
		{"安全边界未超续租", envMarginWindow, "10s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := func(name string) string {
				if name == tc.key {
					return tc.value
				}
				return base(name)
			}
			drift, err := Load(env)
			if err != nil {
				t.Fatal(err)
			}
			var fault *worker.Fault
			if err := drift.Validate(); !errors.As(err, &fault) ||
				fault.Code != worker.CodeInternalFault || fault.Message == "" {
				t.Fatalf("timing drift rejected without registered code and description: %v", err)
			}
		})
	}
}

// TestInRepoPortsFailClosed 核对仓内窄端口不伪造成功、不回落静态凭据。
func TestInRepoPortsFailClosed(t *testing.T) {
	// 材料化端口在没有受管内容通道时必须给出正式依赖错误。
	_, err := governedMaterializer{}.Materialize(t.Context(), worker.Execution{})
	var fault *worker.Fault
	if !errors.As(err, &fault) || fault.Code != worker.CodeAuthorityUnavailable {
		t.Fatalf("材料化端口应失败关闭：%v", err)
	}
	// 读凭据端口同样不得返回可解释为空令牌的结果。
	token, err := governedReadCredentialSource{}.ExecutionReadBearer(
		t.Context(), worker.ExecutionReadCredentialRequest{},
	)
	if token != "" || !errors.As(err, &fault) || fault.Code != worker.CodeAuthorityUnavailable {
		t.Fatalf("读凭据端口应失败关闭：token=%q err=%v", token, err)
	}
}
