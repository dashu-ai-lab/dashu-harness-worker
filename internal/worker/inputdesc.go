package worker

// 一次性执行描述按输入 Schema V1 在宿主发送前做结构校验。
// 13 个必填字段由结构体 json 标签固定，严格解码拒绝重复键、未知字段与尾随第二对象。
// 锁定配置、授权、引用归属与句柄归属另由运行链路校验，不在这里推断。
// 夹具只用于结构校验，摘要为占位值，不用于实际运行。

import (
	"encoding/json"
	"slices"
)

// 描述总字节数按 UTF-8 计，与单帧上限一致；超限不截断降级。
const maxInputDescriptionBytes = 256 * 1024

// $defs/runKey：三个不透明标识与落在安全整数上界内的纪元。
type inputRunKey struct {
	Task    string `json:"task_id"`
	Attempt string `json:"attempt_id"`
	Claim   string `json:"claim_id"`
	Epoch   int64  `json:"epoch"`
}

// agent_role 允许为 null；非空时必须恰好是模板引用与渲染后指令。
type inputAgentRole struct {
	TemplateRef         Ref    `json:"template_ref"`
	RenderedInstruction string `json:"rendered_instruction"`
}

// materials 条目：锁定引用与本次受管句柄，句柄不解释为路径。
type inputMaterial struct {
	Ref    Ref    `json:"ref"`
	Handle string `json:"handle"`
}

// skills 条目：资源引用与挂载句柄，必须是可比较的去重值。
type inputSkill struct {
	ResourceRef Ref    `json:"resource_ref"`
	MountHandle string `json:"mount_handle"`
}

// mcp_tools 条目：资源引用与非空工具键选集。
type inputMCPTool struct {
	ResourceRef Ref      `json:"resource_ref"`
	ToolKeys    []string `json:"tool_keys"`
}

// 顶层 13 个必填字段；缺项在有效值校验中一并拒绝，不补默认值。
type inputDescription struct {
	// 版本固定为 1，不随 SDK 或 profile 漂移。
	SchemaVersion int         `json:"schema_version"`
	RunKey        inputRunKey `json:"run_key"`
	// 三类引用与两类指令按 $defs/ref、$defs/id 核对。
	EffectiveConfigRef Ref    `json:"effective_config_ref"`
	RuntimeProfileRef  Ref    `json:"runtime_profile_ref"`
	ModelRef           Ref    `json:"model_ref"`
	SystemInstruction  string `json:"system_instruction"`
	// 角色可空；非空时复核模板引用与渲染后指令。
	AgentRole       *inputAgentRole `json:"agent_role"`
	UserInstruction string          `json:"user_instruction"`
	// 材料、技能、MCP 选集与内置工具键按 uniqueItems 与 const 校验。
	Materials       []inputMaterial `json:"materials"`
	Skills          []inputSkill    `json:"skills"`
	MCPTools        []inputMCPTool  `json:"mcp_tools"`
	BuiltinToolKeys []string        `json:"builtin_tool_keys"`
	// 工作区句柄为本次受管不透明标识，不解释为路径。
	WorkspaceHandle string `json:"workspace_handle"`
}

// schemaID 对应 $defs/id：只要求非空字符串，不把句柄正则套到不透明标识上。
func schemaID(v string) bool { return len(v) > 0 }

// schemaRef 对应 $defs/ref：三个字段齐全，摘要固定为 sha256 十六进制。
func schemaRef(v Ref) bool {
	return schemaID(v.ID) && schemaID(v.Version) && digestPattern.MatchString(v.Digest)
}

// schemaHandle 对应 $defs/handle；句柄只是本次受管不透明标识，不解释为路径。
func schemaHandle(v string) bool { return bridgeHandlePattern.MatchString(v) }

// uniqueValues 实现 Schema 的 uniqueItems，逐项比较已解析的结构值。
func uniqueValues[T comparable](items []T) bool {
	// 泛型约束为可比较类型，嵌套结构另按规范化 JSON 比较。
	// 只与先前元素比较，避免额外分配去重集合。
	for i, item := range items {
		if slices.Contains(items[:i], item) {
			return false
		}
	}
	return true
}

// valid 只做结构与取值的正向校验，不代表执行授权或隔离已通过。
func (v inputDescription) valid(p0 bool) bool {
	// 结构与取值为正向白名单，任何不合规都立即失败关闭。
	// 版本、三处锁定引用、两类指令与工作区句柄逐项核对。
	if v.SchemaVersion != 1 || !schemaRef(v.EffectiveConfigRef) || !schemaRef(v.RuntimeProfileRef) ||
		!schemaRef(v.ModelRef) || !schemaID(v.SystemInstruction) || !schemaID(v.UserInstruction) ||
		!schemaHandle(v.WorkspaceHandle) {
		return false
	}
	// 纪元必须是 1 至 JavaScript 安全整数上界的整数，不做浮点回退。
	if !schemaID(v.RunKey.Task) || !schemaID(v.RunKey.Attempt) || !schemaID(v.RunKey.Claim) ||
		v.RunKey.Epoch < 1 || v.RunKey.Epoch > maxEpoch {
		return false
	}
	// 角色为 null 时跳过；非空时复核模板引用与渲染后指令。
	if v.AgentRole != nil && (!schemaRef(v.AgentRole.TemplateRef) ||
		!schemaID(v.AgentRole.RenderedInstruction)) {
		return false
	}
	// 三个必填数组分别检查 nil，避免 null 冒充空数组。
	// 必填数组必须显式出现，内置工具键固定为空集合。
	if v.Materials == nil || v.Skills == nil || v.MCPTools == nil ||
		v.BuiltinToolKeys == nil || len(v.BuiltinToolKeys) != 0 {
		return false
	}
	// 材料逐项复核锁定引用与句柄正则。
	for _, m := range v.Materials {
		if !schemaRef(m.Ref) || !schemaHandle(m.Handle) {
			return false
		}
	}
	// 技能逐项复核资源引用与挂载句柄。
	for _, s := range v.Skills {
		if !schemaRef(s.ResourceRef) || !schemaHandle(s.MountHandle) {
			return false
		}
	}
	// MCP 工具选集非空、去重，且每项为非空标识。
	for _, t := range v.MCPTools {
		if !schemaRef(t.ResourceRef) || t.ToolKeys == nil || len(t.ToolKeys) == 0 ||
			!uniqueValues(t.ToolKeys) || slices.Contains(t.ToolKeys, "") {
			return false
		}
	}
	// 数组整体按 uniqueItems 去重，重复引用不得静默合并。
	if !uniqueValues(v.Materials) || !uniqueValues(v.Skills) {
		return false
	}
	// 工具组合按规范化 JSON 去重，避免键顺序影响判定。
	keys := make([]string, 0, len(v.MCPTools))
	for _, t := range v.MCPTools {
		// 序列化失败或重复组合都按结构违规处理。
		raw, err := json.Marshal(t)
		if err != nil || slices.Contains(keys, string(raw)) {
			return false
		}
		keys = append(keys, string(raw))
	}
	// P0-BG 使用 #/$defs/p0，技能与 MCP 工具选集必须为空。
	return !p0 || (len(v.Skills) == 0 && len(v.MCPTools) == 0)
}

// validateInputDescription 校验单个 JSON 描述的字节数与结构，不启动任何执行。
// 严格解码同时拒绝重复键、未知字段、非整数纪元与尾随第二对象。
// p0 为真时按 #/$defs/p0 追加技能与 MCP 工具的空集约束。
func validateInputDescription(raw []byte, p0 bool) error {
	// 超限描述不读取内容，直接按结构违规拒绝。
	if len(raw) == 0 || len(raw) > maxInputDescriptionBytes {
		return ErrInvalid
	}
	// 严格解码复用客户端的重复键、深度与未知字段红线。
	var v inputDescription
	// 校验通过也不代表已取得执行授权或隔离证明。
	if strict(raw, &v) != nil || !v.valid(p0) {
		return ErrInvalid
	}
	// 不展开原因链或远端细节，错误只回结构违规。
	return nil
}
