package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/worker"
)

type fixtureIssuer struct{}

func (fixtureIssuer) ExecutionReadBearer(context.Context, worker.ExecutionReadCredentialRequest) (string, error) {
	return "test-read-token", nil
}

type fixtureMaterializer struct{}

func (fixtureMaterializer) Materialize(context.Context, worker.Execution) (worker.RunStartParams, error) {
	return worker.RunStartParams{
		SystemInstruction: "platform", UserInstruction: "review",
		Materials: []json.RawMessage{}, Skills: []json.RawMessage{}, MCPTools: []json.RawMessage{},
		BuiltinToolKeys: []string{}, WorkspaceHandle: "scratch",
		Provider: "deepseek-official", Model: "deepseek-v4-flash",
	}, nil
}

func writeAssemblyFixture(t *testing.T) func(string) string {
	t.Helper()
	// 在包目录内创建临时目录，避免测试环境对系统临时目录的写入限制。
	dir, err := os.MkdirTemp(".", "assembly-fixture-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	dir, err = filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	readKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert, priv := writeAssemblyCert(t, write, "coord", key, 1)
	readCert, readPriv := writeAssemblyCert(t, write, "read", readKey, 2)
	reissued, _ := writeAssemblyCert(t, write, "reissued", key, 3)
	profile := worker.BridgeProfile{
		ContractProfile:   worker.TargetContractProfile,
		RuntimeProfileRef: worker.Ref{ID: "runtime", Version: "v1", Digest: "sha256:" + strings.Repeat("a", 64)},
		ProtocolVersion:   1, SDKVersion: "0.3.0-rc.4", RuntimeVersion: "0.3.0-rc.4",
		Capabilities: []string{"instruction_layers", "defaults_disabled", "governed_tools", "confirmed_stop"},
	}
	rawProfile, err := json.Marshal(profile)
	if err != nil {
		t.Fatal(err)
	}
	profileFile := write("profile.json", string(rawProfile))
	node := write("node", "#!/bin/sh\nexit 0\n")
	script := write("bridge.mjs", "")
	workspace := filepath.Join(dir, "workspace")
	driverRaw, err := json.Marshal(struct {
		worker.BridgeProfile
		SDKRoot     string `json:"sdk_root"`
		RuntimeRoot string `json:"runtime_root"`
		AdapterPath string `json:"adapter_path"`
		PortsModule string `json:"ports_module"`
	}{profile, dir, workspace, write("adapter.mjs", ""), write("ports.mjs", "")})
	if err != nil {
		t.Fatal(err)
	}
	driverFile := write("driver.json", string(driverRaw))
	settings := map[string]string{
		envBridgeNode: node, envBridgeScript: script, envDriverConfig: driverFile,
		envProfileFile: profileFile, envWorkspace: workspace,
		// 部署夹具显式匹配冻结时间档（60s 领取窗口、10s 续租），不启用候选窗口。
		envReplayWindow: "1m", envMarginWindow: "12s", envRenewWindow: "10s", envPollInterval: "25ms",
		envChildPath: "/usr/bin:/bin", envChildHome: dir, envChildTmpdir: dir, envChildDshHome: dir,
		envReadCA: readCert, envReadCert: readCert, envReadKey: readPriv,
		"HARNESS_WORKER_CA_FILE": cert, "HARNESS_WORKER_CERT_FILE": cert, "HARNESS_WORKER_KEY_FILE": priv,
		"TEST_REISSUED_COORD_CERT":           reissued,
		"HARNESS_WORKER_COORDINATION_ORIGIN": "https://127.0.0.1:8443",
	}
	return func(name string) string { return settings[name] }
}

func writeAssemblyCert(t *testing.T, write func(string, string) string, name string,
	key *ecdsa.PrivateKey, serial int64,
) (string, string) {
	t.Helper()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return write(name+"-cert.txt", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))),
		write(name+"-key.txt", string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})))
}

func TestAssemblyRequiresIndependentExecutionReadTLS(t *testing.T) {
	env := writeAssemblyFixture(t)
	for _, tc := range []struct{ name, cert, key string }{
		{"missing reader", "", ""},
		{"coordination certificate", env("HARNESS_WORKER_CERT_FILE"), env("HARNESS_WORKER_KEY_FILE")},
		{"reissued coordination key", env("TEST_REISSUED_COORD_CERT"), env("HARNESS_WORKER_KEY_FILE")},
		{"mismatched reader key", env(envReadCert), env("HARNESS_WORKER_KEY_FILE")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings := func(name string) string {
				switch name {
				case envReadCert:
					return tc.cert
				case envReadKey:
					return tc.key
				case "HARNESS_WORKER_RECOVERY_FILE", "HARNESS_WORKER_RUNTIME_READ_FILE":
					t.Fatal("static read credentials must not be consulted")
				}
				return env(name)
			}
			if _, err := assembleWithPorts(t.Context(), worker.Scope{}, settings, fixtureMaterializer{}, fixtureIssuer{}); err == nil {
				t.Fatal("accepted missing or reused execution read identity")
			}
		})
	}
}

func TestAssemblyRequiresBothPorts(t *testing.T) {
	env := writeAssemblyFixture(t)
	// 组合根默认装配注入仓内受管端口，配置齐备时可完成离线装配。
	if _, err := assembleGovernedRuntime(t.Context(), worker.Scope{}, env); err != nil {
		t.Fatalf("in-repo governed ports rejected: %v", err)
	}
	// 显式装配仍拒绝任一窄端口缺失，不回落到 nil 端口或演示适配器。
	if _, err := assembleWithPorts(t.Context(), worker.Scope{}, env, fixtureMaterializer{}, nil); err == nil {
		t.Fatal("missing read credential issuer must fail closed")
	}
	if _, err := assembleWithPorts(t.Context(), worker.Scope{}, env, nil, fixtureIssuer{}); err == nil {
		t.Fatal("missing plan materializer must fail closed")
	}
}

func TestAssemblyWithExplicitPorts(t *testing.T) {
	env := writeAssemblyFixture(t)
	if _, err := loadAssemblyPaths(env); err != nil {
		t.Fatalf("assembly paths rejected: %v", err)
	}
	deps, err := assembleWithPorts(t.Context(), worker.Scope{}, env, fixtureMaterializer{}, fixtureIssuer{})
	if err != nil {
		t.Fatal(err)
	}
	if deps.reader == nil || deps.runtime == nil || deps.replay <= 0 || deps.poll <= 0 {
		t.Fatalf("incomplete dependencies: %+v", deps)
	}
	rt, ok := deps.runtime.(*worker.BridgeRuntime)
	if !ok || !rt.SupportsHarnessPlan(rt.Profile.RuntimeProfileRef, 1) {
		t.Fatal("governed runtime assembly did not wire the bridge profile")
	}
}

func TestAssemblyRejectsMismatchedDriverProfile(t *testing.T) {
	env := writeAssemblyFixture(t)
	profile, err := loadProfileFile(env(envProfileFile))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(env(envDriverConfig))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, old, replacement string }{
		{"different profile digest", strings.Repeat("a", 64), strings.Repeat("b", 64)},
		{"different SDK version", "0.3.0-rc.4", "0.3.0-rc.5"},
		{"missing capability", "confirmed_stop", "extra_capability"},
		{"different root", env(envWorkspace), env(envWorkspace) + "-other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := strings.ReplaceAll(string(raw), tc.old, tc.replacement)
			if changed == string(raw) || checkDriverConfig([]byte(changed), profile, env(envWorkspace)) == nil {
				t.Fatal("driver mismatched deployment profile accepted")
			}
		})
	}
}

func TestAssemblyRejectsInvalidPathsAndVersions(t *testing.T) {
	env := writeAssemblyFixture(t)
	for _, tc := range []struct{ name, key, value string }{
		{"relative node", envBridgeNode, "node"},
		{"wrong poll", envPollInterval, "0s"},
		{"missing child path", envChildPath, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orig := env(tc.key)
			custom := func(name string) string {
				if name == tc.key {
					return tc.value
				}
				return env(name)
			}
			if _, err := loadAssemblyPaths(custom); err == nil {
				t.Fatalf("expected rejection for %s", orig)
			}
		})
	}
}
