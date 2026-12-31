package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
	"github.com/dashu-ai-lab/dashu-harness-worker/internal/worker"
)

// 部署装配只接受显式配置；未配置时默认二进制继续拒绝启动。
// 环境变量不含凭据或厂商密钥；运行凭据由 Identity 按受众签发。
const (
	envBridgeNode   = "HARNESS_WORKER_BRIDGE_NODE"
	envBridgeScript = "HARNESS_WORKER_BRIDGE_SCRIPT"
	envDriverConfig = "HARNESS_WORKER_DRIVER_CONFIG"
	envProfileFile  = "HARNESS_WORKER_PROFILE_FILE"
	envWorkspace    = "HARNESS_WORKER_WORKSPACE"
	envReplayWindow = "HARNESS_WORKER_REPLAY_WINDOW"
	envMarginWindow = "HARNESS_WORKER_MARGIN_WINDOW"
	envRenewWindow  = "HARNESS_WORKER_RENEW_WINDOW"
	envPollInterval = "HARNESS_WORKER_POLL_INTERVAL"
	envChildPath    = "HARNESS_WORKER_CHILD_PATH"
	envChildHome    = "HARNESS_WORKER_CHILD_HOME"
	envChildTmpdir  = "HARNESS_WORKER_CHILD_TMPDIR"
	envChildDshHome = "HARNESS_WORKER_CHILD_DSH_HOME"
	envReadCA       = "HARNESS_WORKER_EXECUTION_READ_CA_FILE"
	envReadCert     = "HARNESS_WORKER_EXECUTION_READ_CERT_FILE"
	envReadKey      = "HARNESS_WORKER_EXECUTION_READ_KEY_FILE"
)

type assemblyPaths struct {
	node, script, driverConfig, profileFile, workspace string
	replay, margin, renew, poll                        time.Duration
	childEnv                                           map[string]string
}

func loadAssemblyPaths(env func(string) string) (assemblyPaths, error) {
	var p assemblyPaths
	abs := func(name string) (string, error) {
		v := env(name)
		if !filepath.IsAbs(v) || filepath.Clean(v) != v {
			return "", specconst.Fail(specconst.CodeManagedConfigError,
				fmt.Sprintf("%s requires an absolute clean path", name), nil)
		}
		return v, nil
	}
	for _, item := range []struct {
		name string
		dest *string
	}{
		{envBridgeNode, &p.node}, {envBridgeScript, &p.script},
		{envDriverConfig, &p.driverConfig}, {envProfileFile, &p.profileFile},
		{envWorkspace, &p.workspace},
	} {
		v, err := abs(item.name)
		if err != nil {
			return p, err
		}
		*item.dest = v
	}
	for _, name := range []string{envBridgeNode, envBridgeScript, envDriverConfig, envProfileFile} {
		st, err := os.Stat(env(name))
		if err != nil || !st.Mode().IsRegular() {
			return p, specconst.Fail(specconst.CodeManagedConfigError,
				fmt.Sprintf("%s is not a readable regular file", name), err)
		}
	}
	profile, err := loadProfileFile(p.profileFile)
	if err != nil || !profile.Valid() {
		return p, specconst.Fail(specconst.CodeManagedConfigError, "invalid governed bridge profile", err)
	}
	driverRaw, err := os.ReadFile(p.driverConfig)
	if err != nil || len(driverRaw) == 0 || len(driverRaw) > 16*1024 {
		return p, specconst.Fail(specconst.CodeManagedConfigError, "invalid governed driver config", err)
	}
	if err := checkDriverConfig(driverRaw, profile, p.workspace); err != nil {
		return p, err
	}
	if err := os.MkdirAll(p.workspace, 0o700); err != nil {
		return p, specconst.Wrap(specconst.CodeManagedConfigError, err)
	}
	if st, err := os.Lstat(p.workspace); err != nil || !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return p, specconst.Wrap(specconst.CodeManagedConfigError, err)
	}
	for _, item := range []struct {
		name string
		dest *time.Duration
	}{
		{envReplayWindow, &p.replay}, {envMarginWindow, &p.margin},
		{envRenewWindow, &p.renew}, {envPollInterval, &p.poll},
	} {
		d, err := time.ParseDuration(env(item.name))
		if err != nil || d <= 0 || d > 24*time.Hour {
			return p, specconst.Fail(specconst.CodeManagedConfigError,
				fmt.Sprintf("%s is invalid", item.name), err)
		}
		*item.dest = d
	}
	p.childEnv = map[string]string{}
	for k, name := range map[string]string{
		"PATH": envChildPath, "HOME": envChildHome,
		"TMPDIR": envChildTmpdir, "DSH_HOME": envChildDshHome,
	} {
		v := env(name)
		if !filepath.IsAbs(v) || filepath.Clean(v) != v || strings.ContainsAny(v, "\x00") {
			return p, specconst.Fail(specconst.CodeManagedConfigError,
				fmt.Sprintf("%s requires an absolute clean path", name), nil)
		}
		p.childEnv[k] = v
	}
	p.childEnv[envDriverConfig] = p.driverConfig
	return p, nil
}

// 配置必须锁定相同的完整 profile，禁止仅比对 SDK 版本或 profile ID。
func checkDriverConfig(raw []byte, profile worker.BridgeProfile, workspace string) error {
	var driver struct {
		worker.BridgeProfile
		SDKRoot     string `json:"sdk_root"`
		RuntimeRoot string `json:"runtime_root"`
		AdapterPath string `json:"adapter_path"`
		PortsModule string `json:"ports_module"`
	}
	if json.Unmarshal(raw, &driver) != nil || !driver.Valid() ||
		profile.ContractProfile != worker.TargetContractProfile ||
		driver.ContractProfile != profile.ContractProfile ||
		profile.SDKVersion != worker.FrozenSDKVersion || profile.RuntimeVersion != worker.FrozenSDKVersion ||
		driver.SDKVersion != profile.SDKVersion || driver.RuntimeVersion != profile.RuntimeVersion ||
		driver.RuntimeProfileRef != profile.RuntimeProfileRef || driver.RuntimeRoot != workspace {
		return specconst.Fail(specconst.CodeManagedConfigError,
			"driver config does not match governed profile", nil)
	}
	for _, path := range []string{driver.SDKRoot, driver.AdapterPath, driver.PortsModule} {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path {
			return specconst.Fail(specconst.CodeManagedConfigError, "invalid driver dependency path", nil)
		}
		st, err := os.Stat(path)
		if err != nil || (path == driver.SDKRoot && !st.IsDir()) ||
			(path != driver.SDKRoot && (!st.Mode().IsRegular() || st.Mode().Perm()&0022 != 0)) {
			return specconst.Fail(specconst.CodeManagedConfigError, "invalid driver dependency", err)
		}
	}
	return nil
}

func loadProfileFile(path string) (worker.BridgeProfile, error) {
	var profile worker.BridgeProfile
	raw, err := os.ReadFile(path)
	if err != nil || len(raw) > 16*1024 {
		return profile, specconst.Wrap(specconst.CodeManagedConfigError, err)
	}
	if err := json.Unmarshal(raw, &profile); err != nil {
		return profile, specconst.Fail(specconst.CodeManagedConfigError, "invalid governed profile", err)
	}
	return profile, nil
}

// assembleGovernedRuntime 是部署入口，注入仓内受管窄端口实现。
// 两个实现在权威未接线时于执行期失败关闭，不注入内存 fixture 或静态开发 token。
func assembleGovernedRuntime(ctx context.Context, scope worker.Scope, env func(string) string) (runtimeDependencies, error) {
	return assembleWithPorts(ctx, scope, env, governedMaterializer{}, governedReadCredentialSource{})
}

func assembleWithPorts(_ context.Context, _ worker.Scope, env func(string) string,
	mat worker.PlanMaterializer, issuer worker.ExecutionReadCredentialSource,
) (runtimeDependencies, error) {
	if mat == nil || issuer == nil {
		return runtimeDependencies{}, specconst.Fail(specconst.CodeAuthorizationDown,
			"governed plan materializer or read credential issuer unavailable", nil)
	}
	p, err := loadAssemblyPaths(env)
	if err != nil {
		return runtimeDependencies{}, specconst.Wrap(specconst.CodeManagedConfigError, err)
	}
	profile, err := loadProfileFile(p.profileFile)
	if err != nil {
		return runtimeDependencies{}, specconst.Wrap(specconst.CodeManagedConfigError, err)
	}
	reader, err := assembleExecutionReader(env, issuer)
	if err != nil {
		return runtimeDependencies{}, err
	}
	rt := &worker.BridgeRuntime{
		NodeBin:      p.node,
		BridgeScript: p.script,
		Profile:      profile,
		Workspace:    p.workspace,
		Env:          p.childEnv,
		Materializer: mat,
	}
	return runtimeDependencies{
		reader: reader, runtime: rt,
		replay: p.replay, margin: p.margin, renew: p.renew, poll: p.poll,
	}, nil
}

func assembleExecutionReader(env func(string) string, issuer worker.ExecutionReadCredentialSource) (
	worker.ExecutionReader, error,
) {
	ca, certPath, keyPath := env(envReadCA), env(envReadCert), env(envReadKey)
	coordCertPath := env("HARNESS_WORKER_CERT_FILE")
	for _, path := range []string{ca, certPath, keyPath, coordCertPath} {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path {
			return nil, specconst.Fail(specconst.CodeManagedConfigError,
				"execution read mTLS requires explicit absolute credential paths", nil)
		}
	}
	roots, err := os.ReadFile(ca)
	if err != nil {
		return nil, specconst.Wrap(specconst.CodeManagedConfigError, err)
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil || !independentReader(cert, coordCertPath) {
		return nil, specconst.Wrap(specconst.CodeManagedConfigError, err)
	}
	reader, err := worker.NewScopedExecutionClient(env("HARNESS_WORKER_COORDINATION_ORIGIN"), roots, cert, issuer)
	if err != nil {
		return nil, specconst.Wrap(specconst.CodeManagedConfigError, err)
	}
	return reader, nil
}

// 不接受为同一把私钥重签的证书；两条链的客户端证明须独立。
func independentReader(reader tls.Certificate, coordPath string) bool {
	raw, err := os.ReadFile(coordPath)
	block, _ := pem.Decode(raw)
	if err != nil || block == nil || block.Type != "CERTIFICATE" || len(reader.Certificate) == 0 {
		return false
	}
	coordLeaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return false
	}
	readLeaf, err := x509.ParseCertificate(reader.Certificate[0])
	return err == nil && !bytes.Equal(coordLeaf.RawSubjectPublicKeyInfo, readLeaf.RawSubjectPublicKeyInfo)
}
