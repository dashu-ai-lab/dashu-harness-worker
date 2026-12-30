// 入口接收后按输入 Schema V1 独立校验一次性执行描述。
// 只校验结构与总字节数；锁定配置、授权、引用归属和句柄归属另由宿主与部署权威核对。

export const MAX_INPUT_BYTES = 256 * 1024;
export const SCHEMA_FIELDS = Object.freeze([
  'schema_version', 'run_key', 'effective_config_ref', 'runtime_profile_ref', 'model_ref',
  'system_instruction', 'agent_role', 'user_instruction', 'materials', 'skills',
  'mcp_tools', 'builtin_tool_keys', 'workspace_handle',
]);
const RUN_FIELDS = Object.freeze(['task_id', 'attempt_id', 'claim_id', 'epoch']);
const HANDLE = /^[A-Za-z0-9_-]{1,128}$/;
const DIGEST = /^sha256:[0-9a-f]{64}$/;
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

const shape = (v, fields) => v !== null && typeof v === 'object' && !Array.isArray(v) &&
  Object.keys(v).length === fields.length && fields.every(k => Object.hasOwn(v, k));
const id = v => typeof v === 'string' && v.length > 0;
const handle = v => typeof v === 'string' && HANDLE.test(v);
const ref = v => shape(v, ['id', 'version_id', 'digest']) && id(v.id) && id(v.version_id) &&
  typeof v.digest === 'string' && DIGEST.test(v.digest);
const distinct = v => new Set(v).size === v.length;

// 键顺序不影响深比较；uniqueItems 按结构化相等判定，而不是字段书写顺序。
function canonical(v) {
  if (Array.isArray(v)) return `[${v.map(canonical).join(',')}]`;
  if (v !== null && typeof v === 'object') {
    return `{${Object.keys(v).sort().map(k => `${JSON.stringify(k)}:${canonical(v[k])}`).join(',')}}`;
  }
  return JSON.stringify(v);
}
const distinctObjects = v => distinct(v.map(canonical));

// JSON.parse 会静默保留最后一个重复键，必须单独扫描键集合。
function rejectDuplicateKeys(text) {
  const stack = [];
  for (let i = 0; i < text.length;) {
    const c = text[i];
    if (c === '{') { stack.push(new Set()); i++; continue; }
    if (c === '[') { stack.push(null); i++; continue; }
    if (c === '}' || c === ']') { stack.pop(); i++; continue; }
    if (c !== '"') { i++; continue; }
    let j = i + 1, escaped = false;
    while (j < text.length) {
      if (escaped) { escaped = false; j++; continue; }
      if (text[j] === '\\') { escaped = true; j++; continue; }
      if (text[j] === '"') break;
      j++;
    }
    if (j >= text.length) throw new Error('unterminated string');
    const container = stack.at(-1);
    let k = j + 1;
    while (k < text.length && /\s/.test(text[k])) k++;
    if (container instanceof Set && text[k] === ':') {
      const name = JSON.parse(text.slice(i, j + 1));
      if (container.has(name)) throw new Error('duplicate key');
      container.add(name);
    }
    i = j + 1;
  }
}

// validateInputDescription 返回解析后的描述；任一结构违规即抛错，不启动 Harness。
// p0 为真时按 #/$defs/p0 追加技能与 MCP 工具选集为空的约束。
export function validateInputDescription(text, { p0 = false } = {}) {
  const bytes = typeof text === 'string' ? Buffer.from(text, 'utf8') : Buffer.from(text);
  if (!bytes.length || bytes.length > MAX_INPUT_BYTES) throw new Error('input description limit');
  const body = decoder.decode(bytes);
  rejectDuplicateKeys(body);
  const v = JSON.parse(body); // 尾随第二对象与截断正文在此处被拒绝。
  if (!shape(v, SCHEMA_FIELDS) || v.schema_version !== 1) throw new Error('schema version or fields');
  if (!shape(v.run_key, RUN_FIELDS) || !RUN_FIELDS.slice(0, 3).every(k => id(v.run_key[k])) ||
      !Number.isSafeInteger(v.run_key.epoch) || v.run_key.epoch < 1) throw new Error('run key');
  if (!ref(v.effective_config_ref) || !ref(v.runtime_profile_ref) || !ref(v.model_ref) ||
      !id(v.system_instruction) || !id(v.user_instruction) || !handle(v.workspace_handle)) {
    throw new Error('reference, instruction or handle');
  }
  if (v.agent_role !== null && (!shape(v.agent_role, ['template_ref', 'rendered_instruction']) ||
      !ref(v.agent_role.template_ref) || !id(v.agent_role.rendered_instruction))) {
    throw new Error('agent role');
  }
  if (!Array.isArray(v.materials) || !Array.isArray(v.skills) || !Array.isArray(v.mcp_tools) ||
      !Array.isArray(v.builtin_tool_keys) || v.builtin_tool_keys.length > 0) throw new Error('arrays');
  if (!v.materials.every(x => shape(x, ['ref', 'handle']) && ref(x.ref) && handle(x.handle)) ||
      !v.skills.every(x => shape(x, ['resource_ref', 'mount_handle']) && ref(x.resource_ref) &&
        handle(x.mount_handle))) throw new Error('materials or skills');
  if (!v.mcp_tools.every(x => shape(x, ['resource_ref', 'tool_keys']) && ref(x.resource_ref) &&
      Array.isArray(x.tool_keys) && x.tool_keys.length > 0 && distinct(x.tool_keys) &&
      x.tool_keys.every(id))) throw new Error('mcp tools');
  if (!distinctObjects(v.materials) || !distinctObjects(v.skills) || !distinctObjects(v.mcp_tools)) {
    throw new Error('unique items');
  }
  if (p0 && (v.skills.length > 0 || v.mcp_tools.length > 0)) throw new Error('p0 profile');
  return v;
}
