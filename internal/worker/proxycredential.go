package worker

// 本文件实现 HWCD-03 的每 run_key 宿主模型凭据代理与 HWCD-04 的两个窄端口。
// 每个有效领取独立监听、独立 32 字节本机访问密钥；密钥只存内存且字符串化脱敏。
// 仅在启动 Harness 子进程时注入 DEEPSEEK_BASE_URL 与 DEEPSEEK_API_KEY，
// 业务连接使用 expandTemplates: true 的 ${credential:…} 引用装配，不放厂商明文密钥。
// 沙箱内不启动回环转接 HTTP Server、sidecar 或额外 Model Proxy 进程。
// Harness 经 POST /v1/messages（SSE）私网 HTTPS 直连本次宿主代理。
// 宿主保管并续期网关令牌，撤销准入时一并撤销访问密钥与连接。
// 供应商密钥不下发给沙箱、桌面、员工，也不写入工作区文件。

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 访问密钥固定 32 字节，由 crypto/rand 生成，不来自配置、任务数据或厂商密钥。
const (
	proxyAccessKeyBytes = 32
	envDeepSeekBaseURL  = "DEEPSEEK_BASE_URL"
	envDeepSeekAPIKey   = "DEEPSEEK_API_KEY"
)

// ${credential:…} 是受控装配的引用形状，引用名只取不透明标识，不含明文值。
var credentialReferencePattern = regexp.MustCompile(`^\$\{credential:[A-Za-z0-9_.:-]{1,128}\}$`)

// 阶段只影响环境装配，不改变门禁登记或网关在线验权。
// ProxyStage 区分子进程启动前与启动那一刻；只有启动阶段允许注入受管凭据。
type ProxyStage string

// 准备阶段环境不含受管凭据；启动阶段才一次性注入本次基址与访问密钥。
const (
	ProxyStagePrepare ProxyStage = "PREPARE"
	ProxyStageStart   ProxyStage = "START"
)

// ProxyEndpoint 是宿主为本 run_key 独立监听给出的私网 HTTPS 地址与实例通道。
// 地址和端口只作可达性，绝不作身份；身份由不可伪造通道绑定与访问密钥共同确认。
type ProxyEndpoint struct {
	Address string
	Channel string
}

// 每个有效领取调用一次，返回绑定该领取的私网地址与通道标识。
// ProxyListener 是宿主侧独立监听的窄端口，不由沙箱或任务数据提供。
type ProxyListener interface {
	Listen(context.Context, InvocationGateBinding) (ProxyEndpoint, error)
}

// 字符串化只给固定脱敏文案，日志与恢复记录看不到密钥原文。
// ProxyAccessKey 只保存在宿主内存中；字符串化一律脱敏，不参与 JSON 序列化。
type ProxyAccessKey struct {
	value [proxyAccessKeyBytes]byte
}

// 随机源失败按依赖不可用收敛，不以固定值、时间戳或任务标识降级。
func newProxyAccessKey() (ProxyAccessKey, error) {
	var k ProxyAccessKey
	// 32 字节一次读满；长度与随机性由 crypto/rand 保证。
	if _, err := rand.Read(k.value[:]); err != nil {
		return ProxyAccessKey{}, proxyUnavailable(err)
	}
	return k, nil
}

func (k ProxyAccessKey) String() string   { return "[proxy access key redacted]" }
func (k ProxyAccessKey) GoString() string { return k.String() }

// secret 只在启动子进程的引用装配时短暂字符串化，不写入日志或恢复记录。
// 返回值为 64 个十六进制字符，对应 32 字节本机访问密钥。
func (k ProxyAccessKey) secret() string { return hex.EncodeToString(k.value[:]) }

// 未接线一律失败关闭，不回落共享代理、静态开发 token 或历史密钥。
// proxyUnavailable 把监听、密钥生成或装配未接线收敛为 503002 与原因链。
func proxyUnavailable(cause error) error {
	return specconst.Wrap(specconst.CodeAuthorizationDown, cause)
}

// proxyDenied 把跨 run_key 密钥误用、通道错绑或围栏不符收敛为 403001。
func proxyDenied(cause error) error {
	return specconst.Fail(specconst.CodeForbidden, "", cause)
}

// 装配不合规不自动生成替代配置，也不改正式文档或 Schema 字段。
// proxyManagedRejected 把白名单环境或受管引用装配不合规收敛为 500002。
func proxyManagedRejected(cause error) error {
	return specconst.Fail(specconst.CodeManagedConfigError, "", cause)
}

// 登记只含原四元组、监听地址、通道绑定与内存密钥，不含网关令牌或厂商密钥。
// RunKeyCredentialProxy 是宿主侧每个 run_key 独占的模型代理登记。
type RunKeyCredentialProxy struct {
	binding  InvocationGateBinding
	endpoint ProxyEndpoint
	key      ProxyAccessKey
	revoked  bool
}

// 纪元参与围栏，跨纪元或跨领取的密钥不能靠相同地址蒙混通过。
// proxyBindingValid 核对原四元组，不接收端口或源 IP 自报的领取身份。
func proxyBindingValid(b InvocationGateBinding) bool {
	return id(b.Task) && id(b.Attempt) && id(b.Claim) && b.Epoch > 0 && b.Epoch <= maxEpoch
}

// proxyEndpointValid 只接受固定私网 HTTPS 地址，拒绝沙箱内回环转接形状。
// 地址必须验证固定代理身份，禁止明文跨隔离网络或关闭证书校验。
// 不符合时拒绝领取该 backend 的任务或阻断本次执行，不以不安全通道降级。
func proxyEndpointValid(e ProxyEndpoint) bool {
	// 实例通道绑定是身份要素，缺它即不允许仅凭地址验权。
	if !id(e.Channel) {
		return false
	}
	// HTTPS 基址不接受用户信息、查询参数或片段，避免凭据混入地址。
	u, err := url.Parse(e.Address)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	// 回环与本机域名属于沙箱内转接形状，宿主独立监听不采用。
	host := strings.ToLower(u.Hostname())
	if host == "localhost" || host == "::1" || host == "[::1]" ||
		strings.HasPrefix(host, "127.") || strings.HasSuffix(host, ".localhost") {
		return false
	}
	return true
}

// 登记结果不持久化、不跨进程恢复，重启后必须重新领取并重新装配。
// NewRunKeyCredentialProxy 为本 run_key 建立独立监听与独立 32 字节访问密钥。
// 监听窄端口未接线或地址不安全时失败关闭，不以共享代理或回环转接降级。
func NewRunKeyCredentialProxy(
	ctx context.Context, listener ProxyListener, binding InvocationGateBinding,
) (*RunKeyCredentialProxy, error) {
	// 监听窄端口未接线或原四元组不合法，按必需依赖不可用失败关闭。
	if listener == nil || !proxyBindingValid(binding) {
		return nil, proxyUnavailable(ErrUnavailable)
	}
	// 上下文取消不产生监听或密钥，避免留下半装配的代理登记。
	if err := ctx.Err(); err != nil {
		return nil, proxyUnavailable(err)
	}
	// 每份领取单独调用监听窄端口，不共享宿主全局代理。
	endpoint, err := listener.Listen(ctx, binding)
	if err != nil || !proxyEndpointValid(endpoint) {
		return nil, proxyUnavailable(err)
	}
	// 密钥在该领取内生成，绝不从配置、任务数据或历史文件读回。
	key, err := newProxyAccessKey()
	if err != nil {
		return nil, err
	}
	return &RunKeyCredentialProxy{binding: binding, endpoint: endpoint, key: key}, nil
}

// 零值化不等于已证明连接关闭，停止证明仍以可信运行时为准。
// revoke 撤销本次访问密钥与连接资格，零值化内存中的密钥。
func (p *RunKeyCredentialProxy) revoke() {
	if p == nil {
		return
	}
	p.revoked = true
	p.key = ProxyAccessKey{}
}

// 撤销立即生效，不等待下一轮租约轮询或沙箱自报停止。
// Revoke 由可信停止路径撤销本次代理的密钥与连接。
func (p *RunKeyCredentialProxy) Revoke() { p.revoke() }

// 地址只用于受管装配与可达性判定，不作为身份证据。
// EndpointAddress 只给出本次获准 HTTPS 基址，不暴露访问密钥。
func (p *RunKeyCredentialProxy) EndpointAddress() string {
	if p == nil {
		return ""
	}
	return p.endpoint.Address
}

// Authorize 逐连接核对原围栏、实例通道与本次 32 字节访问密钥。
// 任一不符即按越权拒绝并撤销密钥，端口、源 IP 或单独 Bearer 都不构成身份。
func (p *RunKeyCredentialProxy) Authorize(
	binding InvocationGateBinding, channel, presented string,
) error {
	// 先核对原四元组与不可伪造的实例通道绑定，再核对密钥。
	if p == nil || p.revoked || binding != p.binding || !id(channel) || channel != p.endpoint.Channel {
		p.revoke()
		return proxyDenied(ErrInvalid)
	}
	// 恒定时间比较避免按字符串前缀泄露密钥；长度不符同样越权。
	got, err := hex.DecodeString(presented)
	if err != nil || len(got) != proxyAccessKeyBytes ||
		subtle.ConstantTimeCompare(p.key.value[:], got) != 1 {
		p.revoke()
		return proxyDenied(ErrInvalid)
	}
	// 此处只确认本机访问密钥，不代替网关在线验权或真实发送许可。
	return nil
}

// 白名单形状沿用 sdk-runtime.mjs 的受管装配，不含厂商明文密钥或代理变量。
// 每次调用返回新映射，调用方改写不会污染其他领取的环境。
// ManagedChildEnv 以白名单全量替换子进程环境，不接受父进程继承项。
func ManagedChildEnv(runtimeDir string) map[string]string {
	env := map[string]string{
		"PATH": "/usr/bin:/bin", "DO_NOT_TRACK": "1", "TZ": "UTC",
	}
	for _, name := range []string{"HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME",
		"XDG_CACHE_HOME", "TMPDIR", "TMP", "TEMP"} {
		env[name] = runtimeDir
	}
	return env
}

// ChildEnvironment 返回白名单全量替换后的子进程环境；只有启动阶段注入受管凭据。
func (p *RunKeyCredentialProxy) ChildEnvironment(
	stage ProxyStage, runtimeDir string,
) (map[string]string, error) {
	// 私有运行目录必须绝对且已规范化；已撤销代理不再产生装配。
	if p == nil || p.revoked || !filepath.IsAbs(runtimeDir) || filepath.Clean(runtimeDir) != runtimeDir {
		return nil, proxyManagedRejected(ErrInvalid)
	}
	// 全量替换父进程环境，只保留受管白名单。
	env := ManagedChildEnv(runtimeDir)
	// 准备阶段、事件处理与帧读取阶段都不含受管凭据。
	if stage == ProxyStagePrepare {
		return env, nil
	}
	// 未知阶段或地址不安全一律拒绝启动，不生成替代配置。
	if stage != ProxyStageStart || !proxyEndpointValid(p.endpoint) {
		return nil, proxyManagedRejected(ErrInvalid)
	}
	// 仅启动 Harness 子进程时设置本次 HTTPS 基址与 32 字节本机访问密钥。
	// 密钥不是厂商 API Key，也不进入执行描述、journal 或通用环境。
	env[envDeepSeekBaseURL] = p.endpoint.Address
	env[envDeepSeekAPIKey] = p.key.secret()
	return env, nil
}

// CredentialTemplate 描述受管连接的 ${credential:…} 引用装配，不承载明文密钥。
// expandTemplates 必须为真，且所有值只能是凭据引用而非渲染后明文。
type CredentialTemplate struct {
	ExpandTemplates bool              `json:"expandTemplates"`
	Headers         map[string]string `json:"headers"`
}

// 引用由受控提供方按 run_key、连接与凭据版本解析，Worker 不代填明文。
// ValidateCredentialTemplate 核对引用形状；明文值、空选集或未展开配置均拒绝启动。
func ValidateCredentialTemplate(t CredentialTemplate) error {
	// expandTemplates 为真且引用集非空才属于受管装配。
	if !t.ExpandTemplates || len(t.Headers) == 0 {
		return proxyManagedRejected(ErrInvalid)
	}
	// 逐项核对引用名与 ${credential:…} 形状，不接受渲染后明文。
	for name, value := range t.Headers {
		if !id(name) || !credentialReferencePattern.MatchString(value) {
			return proxyManagedRejected(ErrInvalid)
		}
	}
	return nil
}

// ReadPrivateKeyFile 按 HWCD-04 校验私钥为 0600 普通文件后才读回内存。
// Lstat 拒绝符号链接；私钥内容不进入错误描述、原因链、日志或恢复记录。
// 权限校验与内容读取之间不写日志，错误只携带登记码与安全描述。
func ReadPrivateKeyFile(path string) ([]byte, error) {
	// 相对路径与非规范化路径不接受，避免工作区内任意相对定位。
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, proxyManagedRejected(ErrInvalid)
	}
	// 0600 普通文件是唯一可接受形状，符号链接与目录直接拒绝。
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm() != 0o600 {
		return nil, proxyManagedRejected(ErrInvalid)
	}
	// 读取上限用于防止把大文件误当私钥读入内存。
	raw, err := os.ReadFile(path)
	if err != nil || len(raw) == 0 || len(raw) > 64*1024 {
		return nil, proxyManagedRejected(ErrInvalid)
	}
	return raw, nil
}
