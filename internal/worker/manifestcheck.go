package worker

// 本文件实现 HWCD-06 的冻结版本与受管装配可追溯校验。
// 三个 SDK manifest 的 name 与 0.3.0-rc.4 版本、私有空 runtimeDir 与受管 patch
// 均由部署方观察事实核对；校验失败返回已登记码与可安全展示描述，不生成替代配置。
// SSE-04 六项协议覆盖与非流式 model-gateway-adapter 保持隔离试点与 GATE_PENDING，
// 不写成 P0-BG 放行组件，也不登记为放行证据或静态校验结论的提级。
// 受管 patch 字段形状沿用 sdk-runtime.mjs，不新增正式文档或 Schema 字段。
// 版本冻结与「已启用／已部署」分离，本文件不据本机工具链或静态校验提级。
// 任何一项观察事实缺失都按失败关闭处理，不以包存在性或本地兜底推断。

import (
	"path/filepath"
	"slices"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// frozenSDKManifestNames 是三个 SDK package.json 的冻结包名登记，顺序固定。
// 版本统一取 bridgeruntime.go 已登记的 FrozenSDKVersion，latest 与浮动标签不接受。
var frozenSDKManifestNames = [...]string{
	"@deepseek-ai/dsh-sdk-client", "@deepseek-ai/dsh", "@deepseek-ai/dsh-sdk-minimal",
}

// patchToolRegistry 是工具选集插件；受管装配只允许空选集，不启用原生工具集。
const patchToolRegistry = "tool-registry-native"

// patchDefaultsDisabled 是默认模型、认证、工具与重试插件的必须禁用清单。
// 清单与 sdk-runtime.mjs 的 managed.patch.yml 逐项对应，不在此自造插件名。
var patchDefaultsDisabled = [...]string{
	"llm-deepseek", "deepseek-llm-api-extensions", "deepseek-auth",
	"session-log-deepseek", "plugin-package-inventory-deepseek",
	"tool-fs", "persistent-bash", "persistent-pwsh", "terminal-bash", "terminal-pwsh",
	"mcp-resources", "pty", "subprocess", "sandbox-policy", "llm-retry",
}

// gatedReleaseComponents 是冻结前不得写入 P0-BG 放行口径的两个候选标识。
// 非流式网关适配器与 SSE-04 六项协议覆盖的责任域仍属联合评审方。
var gatedReleaseComponents = [...]string{"SSE_04", "model-gateway-adapter"}

// SDKManifest 只读取 package.json 的 name 与 version 两项，不扩展报文字段。
type SDKManifest struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// ManagedPatchEntry 是受管 patch 的一条插件登记；id 与 disabled 沿用受管装配。
// Allow 是本地对 config.allow 空选集的观察投影，不参与序列化，不承载工具正文。
type ManagedPatchEntry struct {
	ID       string   `json:"id"`
	Disabled bool     `json:"disabled"`
	Allow    []string `json:"-"`
}

// ManagedAssembly 是部署方观察到的受管装配事实，不由任务数据或 SDK 存在性推断。
// RuntimePrivate 与 RuntimeEmpty 分别对应私有目录权限与空目录两项独立观察。
type ManagedAssembly struct {
	Manifests      [3]SDKManifest
	RuntimeDir     string
	RuntimePrivate bool
	RuntimeEmpty   bool
	Patch          []ManagedPatchEntry
}

// managedAssemblyRejected 把版本漂移、目录非空或 patch 启用收敛为 500002 与原因链。
// 描述取登记表唯一文案，拒绝后不自动生成替代配置或回落旧兼容形状。
func managedAssemblyRejected(cause error) error {
	return specconst.Fail(specconst.CodeManagedConfigError, "", cause)
}

// ParseSDKManifests 严格解析部署方给出的三份 package.json 投影。
// 重复键、额外字段或尾随数据都按托管配置错误拒绝，不做宽松兼容。
// 解析结果仍须经 CheckManagedAssembly 核对冻结版本与目录事实。
func ParseSDKManifests(raws [3][]byte) ([3]SDKManifest, error) {
	var out [3]SDKManifest
	// 三份投影顺序与冻结包名登记一致，不按文件名或目录顺序替换。
	for i, raw := range raws {
		if strict(raw, &out[i]) != nil {
			return out, managedAssemblyRejected(ErrInvalid)
		}
	}
	return out, nil
}

// checkManagedPatch 核对默认模型、认证、工具与重试插件均被禁用。
// 缺项、重复项、启用项或工具选集非空都拒绝启动，不静默忽略授权选择。
// 该校验只覆盖禁用项与空工具选集，不赋予任何候选插件启用权限。
func checkManagedPatch(entries []ManagedPatchEntry) error {
	// 登记表逐条去重，重复或未知插件都按装配漂移拒绝。
	seen := map[string]bool{}
	for _, e := range entries {
		if seen[e.ID] {
			return managedAssemblyRejected(ErrInvalid)
		}
		seen[e.ID] = true
		// 工具选集插件只允许空选集，不能以 disabled 形状冒充受管装配。
		if e.ID == patchToolRegistry {
			if e.Disabled || len(e.Allow) != 0 {
				return managedAssemblyRejected(ErrInvalid)
			}
			continue
		}
		// 其余默认插件必须在禁用清单内且明确禁用，不带工具选集。
		if !slices.Contains(patchDefaultsDisabled[:], e.ID) || !e.Disabled || len(e.Allow) != 0 {
			return managedAssemblyRejected(ErrInvalid)
		}
	}
	for _, name := range patchDefaultsDisabled {
		if !seen[name] {
			return managedAssemblyRejected(ErrInvalid)
		}
	}
	if !seen[patchToolRegistry] {
		return managedAssemblyRejected(ErrInvalid)
	}
	return nil
}

// CheckManagedAssembly 是启动入口的受管装配校验，失败一律拒绝启动。
// 校验只登记事实，不代表契约联签、真实联验或生产放行。
// 校验通过只说明装配事实符合冻结基线，不构成首次业务出站许可。
func CheckManagedAssembly(a ManagedAssembly) error {
	// 三份 manifest 按固定顺序核对包名与冻结版本，任一漂移即拒绝。
	for i, name := range frozenSDKManifestNames {
		if a.Manifests[i].Name != name || a.Manifests[i].Version != FrozenSDKVersion {
			return managedAssemblyRejected(ErrInvalid)
		}
	}
	// runtimeDir 必须是绝对、规范化的私有空目录，不自动生成替代目录。
	if !filepath.IsAbs(a.RuntimeDir) || filepath.Clean(a.RuntimeDir) != a.RuntimeDir ||
		!a.RuntimePrivate || !a.RuntimeEmpty {
		return managedAssemblyRejected(ErrInvalid)
	}
	return checkManagedPatch(a.Patch)
}

// ValidateReleaseComponents 拒绝把 GATE_PENDING 候选写成 P0-BG 放行组件。
// 同时核对候选台账仍默认关闭且无候选路由，不改写台账状态或证据等级。
func ValidateReleaseComponents(components []string) error {
	// 显式启用请求不能改变候选默认关闭状态；台账被提级按托管配置错误收敛。
	if CandidateEnabled(CandidateSSE04, true) || len(CandidateRoutes()) != 0 {
		return managedAssemblyRejected(ErrInvalid)
	}
	for _, c := range components {
		// SSE-04 与非流式网关适配器在冻结前只作隔离试点，不写入放行证据。
		if slices.Contains(gatedReleaseComponents[:], c) {
			return specconst.Fail(specconst.CodeForbidden, "", ErrInvalid)
		}
	}
	return nil
}
