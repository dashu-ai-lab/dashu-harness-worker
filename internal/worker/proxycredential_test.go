package worker

// 本文件用表驱动 t.Run 核对 HWCD-03 与 HWCD-04 的可隔离实现。
// 覆盖两个 run_key 密钥不可互用、32 字节密钥与脱敏、仅启动时注入、白名单环境、
// 回环转接红线、${credential:…} 引用形状与 0600 普通文件私钥读回。
// 测试只使用仓内窄端口与临时文件，不依赖外部 SDK、网络或代理进程。

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// proxyListenerFunc 让独立监听在测试中只返回宿主侧登记事实，不打开套接字。
type proxyListenerFunc func(context.Context, InvocationGateBinding) (ProxyEndpoint, error)

func (f proxyListenerFunc) Listen(
	ctx context.Context, b InvocationGateBinding,
) (ProxyEndpoint, error) {
	return f(ctx, b)
}

func proxyTestBinding(claim string, epoch int64) InvocationGateBinding {
	return InvocationGateBinding{Task: "task1", Attempt: "attempt1", Claim: claim, Epoch: epoch}
}

func proxyTestListener(address, channel string) ProxyListener {
	return proxyListenerFunc(func(context.Context, InvocationGateBinding) (ProxyEndpoint, error) {
		return ProxyEndpoint{Address: address, Channel: channel}, nil
	})
}

func proxyTestNew(t *testing.T, claim, channel, address string, epoch int64) *RunKeyCredentialProxy {
	t.Helper()
	p, err := NewRunKeyCredentialProxy(t.Context(), proxyTestListener(address, channel),
		proxyTestBinding(claim, epoch))
	if err != nil {
		t.Fatalf("独立代理建立失败：%v", err)
	}
	return p
}

func proxyKeyOf(t *testing.T, p *RunKeyCredentialProxy, dir string) string {
	t.Helper()
	env, err := p.ChildEnvironment(ProxyStageStart, dir)
	if err != nil {
		t.Fatal(err)
	}
	return env[envDeepSeekAPIKey]
}

// assertRegisteredCode 核对错误带已登记码与可安全展示描述。
func assertRegisteredCode(t *testing.T, err error, want int) {
	t.Helper()
	code, message, ok := specconst.CodeOf(err)
	if err == nil || !ok || message == "" || code != want {
		t.Fatalf("错误未按登记码 %d 收敛：%v", want, err)
	}
	if _, registered := specconst.RegisteredCodes()[code]; !registered {
		t.Fatalf("使用未登记编号：%d", code)
	}
}

// TestRunKeyProxyIndependentKeys 核对两个 run_key 各自独立监听与 32 字节密钥不可互用。
func TestRunKeyProxyIndependentKeys(t *testing.T) {
	dir := t.TempDir()
	a := proxyTestNew(t, "claim-a", "channel-a", "https://proxy-a.internal:8443", 1)
	b := proxyTestNew(t, "claim-b", "channel-b", "https://proxy-b.internal:8444", 2)
	keyA, keyB := proxyKeyOf(t, a, dir), proxyKeyOf(t, b, dir)
	if a.EndpointAddress() == b.EndpointAddress() || keyA == keyB {
		t.Fatal("两个 run_key 未使用独立监听与独立访问密钥")
	}
	for _, tc := range []struct {
		name, want string
	}{
		{"领取A密钥", keyA}, {"领取B密钥", keyB},
	} {
		t.Run(tc.name+"/长度与脱敏", func(t *testing.T) {
			raw, err := hex.DecodeString(tc.want)
			if err != nil || len(raw) != proxyAccessKeyBytes || proxyAccessKeyBytes != 32 {
				t.Fatalf("访问密钥不是 32 字节随机值：len=%d err=%v", len(raw), err)
			}
			var k ProxyAccessKey
			copy(k.value[:], raw)
			if fmt.Sprint(k) != k.String() || !strings.Contains(fmt.Sprintf("%#v", k), "redacted") ||
				strings.Contains(fmt.Sprint(k), tc.want) {
				t.Fatal("凭据对象字符串化未脱敏")
			}
		})
	}
	for _, tc := range []struct {
		name    string
		proxy   *RunKeyCredentialProxy
		binding InvocationGateBinding
		channel string
		key     string
	}{
		{"A用自身密钥", a, proxyTestBinding("claim-a", 1), "channel-a", keyA},
		{"A误用B密钥", a, proxyTestBinding("claim-a", 1), "channel-a", keyB},
		{"B误用A密钥", b, proxyTestBinding("claim-b", 2), "channel-b", keyA},
		{"跨领取围栏", a, proxyTestBinding("claim-b", 2), "channel-a", keyA},
		{"通道错绑", a, proxyTestBinding("claim-a", 1), "channel-b", keyA},
		{"仅凭端口与地址", a, proxyTestBinding("claim-a", 1), "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.proxy.Authorize(tc.binding, tc.channel, tc.key)
			if tc.name == "A用自身密钥" {
				if err != nil {
					t.Fatalf("本次密钥被拒绝：%v", err)
				}
				return
			}
			assertRegisteredCode(t, err, specconst.CodeForbidden)
		})
	}
}

// TestRunKeyProxyInjectOnlyAtStart 核对仅启动时注入受管基址与密钥。
func TestRunKeyProxyInjectOnlyAtStart(t *testing.T) {
	dir := t.TempDir()
	p := proxyTestNew(t, "claim1", "channel-1", "https://proxy.internal:8443", 1)
	prepared, err := p.ChildEnvironment(ProxyStagePrepare, dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := prepared[envDeepSeekBaseURL]; exists {
		t.Fatal("准备阶段已注入受管模型基址")
	}
	if _, exists := prepared[envDeepSeekAPIKey]; exists {
		t.Fatal("准备阶段已注入访问密钥")
	}
	started, err := p.ChildEnvironment(ProxyStageStart, dir)
	if err != nil {
		t.Fatal(err)
	}
	if started[envDeepSeekBaseURL] != p.EndpointAddress() || started[envDeepSeekAPIKey] != proxyKeyOf(t, p, dir) {
		t.Fatal("启动阶段未注入本次受管基址与访问密钥")
	}
	if _, err := p.ChildEnvironment(ProxyStage("UNKNOWN"), dir); err == nil {
		t.Fatal("未知阶段不得注入受管凭据")
	}
}

// TestRunKeyProxyWhitelistExcludesVendorSecret 核对白名单全量替换不含厂商明文密钥。
func TestRunKeyProxyWhitelistExcludesVendorSecret(t *testing.T) {
	dir := t.TempDir()
	p := proxyTestNew(t, "claim1", "channel-1", "https://proxy.internal:8443", 1)
	env, err := p.ChildEnvironment(ProxyStageStart, dir)
	if err != nil {
		t.Fatal(err)
	}
	const vendorSecret = "sk-vendor-plaintext-secret"
	for _, tc := range []struct {
		name, forbidden string
	}{
		{"厂商明文值", vendorSecret},
		{"厂商密钥变量", "DEEPSEEK_API_TOKEN"},
		{"其他厂商密钥", "OPENAI_API_KEY"},
		{"代理变量", "HTTP_PROXY"},
		{"注入变量", "NODE_OPTIONS"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for key, value := range env {
				if key == tc.forbidden || strings.Contains(value, tc.forbidden) {
					t.Fatalf("白名单环境出现 %s：%s=%s", tc.forbidden, key, value)
				}
			}
		})
	}
	base := ManagedChildEnv(dir)
	if len(base) == 0 || len(env) != len(base)+2 {
		t.Fatal("启动环境不是白名单全量替换加两项受管凭据")
	}
	for key := range base {
		if _, exists := env[key]; !exists {
			t.Fatalf("白名单项被丢弃：%s", key)
		}
	}
}

// TestRunKeyProxyEndpointRedLines 核对不安全地址与未接线监听失败关闭。
func TestRunKeyProxyEndpointRedLines(t *testing.T) {
	for _, tc := range []struct {
		name     string
		listener ProxyListener
	}{
		{"监听未接线", nil},
		{"回环地址", proxyTestListener("https://127.0.0.1:8443", "channel-1")},
		{"本机域名", proxyTestListener("https://localhost:8443", "channel-1")},
		{"明文HTTP", proxyTestListener("http://proxy.internal:8443", "channel-1")},
		{"带查询参数", proxyTestListener("https://proxy.internal:8443/v1?key=1", "channel-1")},
		{"缺实例通道", proxyTestListener("https://proxy.internal:8443", "")},
		{"监听返回失败", proxyListenerFunc(func(context.Context, InvocationGateBinding) (ProxyEndpoint, error) {
			return ProxyEndpoint{}, ErrUnavailable
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := NewRunKeyCredentialProxy(t.Context(), tc.listener, proxyTestBinding("claim1", 1))
			if p != nil {
				t.Fatal("不安全装配仍建立代理")
			}
			assertRegisteredCode(t, err, specconst.CodeAuthorizationDown)
		})
	}
}

// TestProxyCredentialNoSandboxRelay 核对宿主代理不引入沙箱内转接服务或额外进程。
func TestProxyCredentialNoSandboxRelay(t *testing.T) {
	src, err := os.ReadFile("proxycredential.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, banned := range []string{"net/http", "os/exec", "exec.Command(", "http.Server", "httptest"} {
		if strings.Contains(string(src), banned) {
			t.Fatalf("宿主代理引入沙箱内转接依赖：%s", banned)
		}
	}
}

// TestCredentialTemplateReferencedAssembly 核对 expandTemplates 与 ${credential:…} 形状。
func TestCredentialTemplateReferencedAssembly(t *testing.T) {
	for _, tc := range []struct {
		name    string
		tpl     CredentialTemplate
		wantErr bool
	}{
		{"受管引用", CredentialTemplate{ExpandTemplates: true,
			Headers: map[string]string{"X-App-Id": "${credential:ORDERS_APP_ID}"}}, false},
		{"未展开模板", CredentialTemplate{Headers: map[string]string{"X-App-Id": "${credential:APP_ID}"}}, true},
		{"明文值", CredentialTemplate{ExpandTemplates: true,
			Headers: map[string]string{"X-App-Key": "sk-vendor-plaintext"}}, true},
		{"空引用集", CredentialTemplate{ExpandTemplates: true}, true},
		{"形状漂移", CredentialTemplate{ExpandTemplates: true,
			Headers: map[string]string{"X-App-Id": "${secret:APP_ID}"}}, true},
		{"引用名非法", CredentialTemplate{ExpandTemplates: true,
			Headers: map[string]string{"X-App-Id": "${credential:APP ID}"}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateCredentialTemplate(tc.tpl)
			if tc.wantErr {
				assertRegisteredCode(t, err, specconst.CodeManagedConfigError)
				return
			}
			if err != nil {
				t.Fatalf("受管引用装配被拒绝：%v", err)
			}
		})
	}
}

// TestReadPrivateKeyFilePermissions 核对私钥必须是 0600 普通文件。
func TestReadPrivateKeyFilePermissions(t *testing.T) {
	dir := t.TempDir()
	strict := filepath.Join(dir, "strict")
	loose := filepath.Join(dir, "loose")
	link := filepath.Join(dir, "linked")
	const content = "private-key-material-for-isolation-test"
	if err := os.WriteFile(strict, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(loose, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(strict, link); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, path string
		wantOK     bool
	}{
		{"0600普通文件", strict, true},
		{"0644权限过宽", loose, false},
		{"符号链接", link, false},
		{"目录", dir, false},
		{"文件缺失", filepath.Join(dir, "missing"), false},
		{"相对路径", "strict", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := ReadPrivateKeyFile(tc.path)
			if tc.wantOK {
				if err != nil || string(raw) != content {
					t.Fatalf("0600 普通文件读回失败：%v", err)
				}
				return
			}
			assertRegisteredCode(t, err, specconst.CodeManagedConfigError)
			if len(raw) != 0 {
				t.Fatal("拒绝后仍返回私钥内容")
			}
		})
	}
}
