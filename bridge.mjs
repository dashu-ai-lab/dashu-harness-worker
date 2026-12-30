import { pathToFileURL } from 'node:url';
import { MAX_INPUT_BYTES, validateInputDescription } from './input-schema.mjs';
import { CONFIG_VERSION_ID, SCHEMA_VERSION, TARGET_CONTRACT } from './sdk-runtime.mjs';

const MAX_FRAME = 256 * 1024;
const VERSION = SCHEMA_VERSION;
const REQUIRED = Object.freeze(['instruction_layers', 'defaults_disabled', 'governed_tools', 'confirmed_stop']);
export const summaries = Object.freeze({
  READY: 'Execution prepared', PROGRESS: 'Execution in progress',
  TOOL_OBSERVED: 'Tool activity observed', ARTIFACT_OBSERVED: 'Artifact activity observed',
});
const states = ['COMPLETED', 'FAILED', 'STOPPED', 'UNKNOWN'];
const eventFields = ['schema_version', 'frame_type', 'run_key', 'sequence', 'kind', 'summary'];
const eventOptional = ['invocation_refs', 'artifact_refs'];
const resultFields = ['schema_version', 'frame_type', 'run_key', 'state', 'artifact_refs', 'evidence_refs', 'reason'];
const inputFields = ['schema_version', 'run_key', 'effective_config_ref', 'runtime_profile_ref', 'model_ref',
  'system_instruction', 'agent_role', 'user_instruction', 'materials', 'skills', 'mcp_tools',
  'builtin_tool_keys', 'workspace_handle'];

const shape = (v, fields) => v !== null && typeof v === 'object' && !Array.isArray(v) &&
  Object.keys(v).length === fields.length && fields.every(k => Object.hasOwn(v, k));
const key = v => typeof v === 'string' && /^[A-Za-z0-9_.:-]{1,128}$/.test(v) && v !== '.' && v !== '..';
const handle = v => typeof v === 'string' && /^[A-Za-z0-9_-]{1,128}$/.test(v);
const boundedText = (v, max) => typeof v === 'string' && v.trim().length > 0 && Buffer.byteLength(v) <= max;
const ref = v => shape(v, ['id', 'version_id', 'digest']) && key(v.id) && key(v.version_id) &&
  typeof v.digest === 'string' && /^sha256:[a-f0-9]{64}$/.test(v.digest);
const list = (v, validate, max = 100) => Array.isArray(v) && v.length <= max && v.every(validate);
const unique = v => new Set(v).size === v.length;
const runFields = ['task_id', 'attempt_id', 'claim_id', 'epoch'];
const runKey = v => shape(v, runFields) && runFields.slice(0, 3).every(k => key(v[k])) &&
  Number.isSafeInteger(v.epoch) && v.epoch > 0;
const refEq = (a, b) => ref(a) && ref(b) && a.id === b.id && a.version_id === b.version_id && a.digest === b.digest;
const withHandle = (v, field, name) => shape(v, [field, name]) && ref(v[field]) && handle(v[name]);
const frameShape = (v, required, optional) => required.every(k => Object.hasOwn(v, k)) &&
  Object.keys(v).every(k => required.includes(k) || optional.includes(k));
const ids = v => Array.isArray(v) && v.length <= 100 && v.every(x => typeof x === 'string' && x.length > 0) &&
  unique(v);
const refs = v => Array.isArray(v) && v.length <= 100 && v.every(ref) && unique(v.map(x =>
  JSON.stringify([x.id, x.version_id, x.digest])));

// 输出 Schema 的 4 条 if/then：状态与原因必须精确绑定，不接受诊断原文。
function validStateReason(state, reason) {
  switch (state) {
    case 'COMPLETED': return reason === null;
    case 'FAILED': return reason === 'PREPARE_FAILED' || reason === 'RUNTIME_FAILED';
    case 'STOPPED': return reason === 'STOP_REQUESTED';
    case 'UNKNOWN': return reason === 'OUTCOME_UNKNOWN';
    default: return false;
  }
}

// 单帧按输出 Schema 的 oneOf 两分支校验；流级顺序由宿主另行校验。
export function validateOutputFrame(v) {
  if (v === null || typeof v !== 'object' || Array.isArray(v) || v.schema_version !== VERSION ||
      !runKey(v.run_key)) return false;
  if (v.frame_type === 'EVENT') {
    return frameShape(v, eventFields, eventOptional) && Number.isSafeInteger(v.sequence) && v.sequence > 0 &&
      Object.hasOwn(summaries, v.kind) && v.summary === summaries[v.kind] && [...v.summary].length <= 512 &&
      (v.invocation_refs === undefined || ids(v.invocation_refs)) &&
      (v.artifact_refs === undefined || refs(v.artifact_refs));
  }
  if (v.frame_type === 'RESULT') {
    return shape(v, resultFields) && validStateReason(v.state, v.reason) &&
      refs(v.artifact_refs) && ids(v.evidence_refs);
  }
  return false;
}

// 入口接收后按输入 Schema V1 独立复查实际字节：13 字段、重复键、尾随第二对象与超限。
// 只接受一份描述，以输入关闭界定结束，不解析请求 ID、方法或后续请求。
async function readDescription(input) {
  const chunks = [];
  let size = 0;
  for await (const chunk of input) {
    const b = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    size += b.length;
    if (size > MAX_INPUT_BYTES) throw new Error('input description limit');
    chunks.push(b);
  }
  if (size === 0) throw new Error('missing input description');
  return validateInputDescription(Buffer.concat(chunks, size));
}

// 结构通过后仍按目标档核对锁定引用与 P0 选集，不把结构校验当作授权。
function validStart(p) {
  if (!shape(p, inputFields) || p.schema_version !== VERSION) return false;
  if (!runKey(p.run_key) || !ref(p.effective_config_ref) ||
      p.effective_config_ref.version_id !== CONFIG_VERSION_ID ||
      !ref(p.runtime_profile_ref) || !ref(p.model_ref) || !handle(p.workspace_handle) ||
      !boundedText(p.system_instruction, 64 * 1024) || !boundedText(p.user_instruction, 16 * 1024) ||
      !list(p.materials, v => withHandle(v, 'ref', 'handle')) ||
      !list(p.skills, v => withHandle(v, 'resource_ref', 'mount_handle')) ||
      !list(p.mcp_tools, v => shape(v, ['resource_ref', 'tool_keys']) && ref(v.resource_ref) &&
        list(v.tool_keys, key) && v.tool_keys.length > 0 && unique(v.tool_keys)) ||
      !list(p.builtin_tool_keys, key, 0)) return false;
  const role = p.agent_role;
  return (role === null || (shape(role, ['template_ref', 'rendered_instruction']) &&
    ref(role.template_ref) && boundedText(role.rendered_instruction, 64 * 1024))) &&
    unique([...p.skills, ...p.mcp_tools].map(v => v.resource_ref.id)) &&
    unique(p.materials.map(v => v.ref.id));
}

function validProfile(v) {
  // Supplied only by deployment assembly, not inferred from task data or SDK package presence.
  // 契约档由可信部署登记锁定，不接受 PILOT/旧兼容形状或浮动版本标签。
  return shape(v, ['contract_profile', 'runtime_profile_ref', 'protocol_version', 'sdk_version',
    'runtime_version', 'capabilities']) && v.contract_profile === TARGET_CONTRACT &&
    ref(v.runtime_profile_ref) && v.protocol_version === VERSION && key(v.sdk_version) && key(v.runtime_version) &&
    list(v.capabilities, key, REQUIRED.length) && unique(v.capabilities) && REQUIRED.every(k => v.capabilities.includes(k));
}

// 单帧只按输出 Schema 的 EVENT 分支编码固定脱敏摘要，不写入提示词、工具原文或内部推理。
function eventFrame(keyValue, sequence, kind) {
  return { schema_version: VERSION, frame_type: 'EVENT', run_key: keyValue, sequence,
    kind, summary: summaries[kind] };
}

const distinctRefs = v => unique(v.map(x => JSON.stringify([x.id, x.version_id, x.digest])));

// 证据引用是不含正文的不透明标识；驱动/权威端口给出的受管 Ref 只保留 id。
function evidenceIds(v) {
  if (!Array.isArray(v) || v.length > 100) return null;
  const ids = v.map(x => x !== null && typeof x === 'object' ? x.id : x);
  return ids.every(x => typeof x === 'string' && x.length > 0) && unique(ids) ? ids : null;
}

// 结果状态—原因组合固定按输出 Schema 的 4 条 if/then，不采用驱动诊断原文。
function resultFrame(keyValue, raw) {
  const unknown = { schema_version: VERSION, frame_type: 'RESULT', run_key: keyValue,
    state: 'UNKNOWN', artifact_refs: [], evidence_refs: [], reason: 'OUTCOME_UNKNOWN' };
  if (!states.includes(raw?.state) || raw.state === 'UNKNOWN') return unknown;
  let reason = null;
  if (raw.state === 'FAILED') reason = raw.reason;
  else if (raw.state === 'STOPPED') reason = 'STOP_REQUESTED';
  if (!validStateReason(raw.state, reason)) return unknown; // 旧兼容原因不降级解释。
  const artifacts = raw.artifact_refs, ids = evidenceIds(raw.evidence_refs);
  if (!Array.isArray(artifacts) || artifacts.length > 100 || !artifacts.every(ref) || !distinctRefs(artifacts) ||
      !ids || ids.length === 0 || (raw.state === 'COMPLETED' && artifacts.length === 0)) return unknown;
  return { schema_version: VERSION, frame_type: 'RESULT', run_key: keyValue, state: raw.state,
    artifact_refs: artifacts, evidence_refs: ids, reason };
}

// Only a separately verified driver may perform SDK calls or access a governed gateway.
// Exporting this transport for testing does not register a driver in the executable path.
// signal 由可信运行时的停止信号驱动；停止时不发取消 RPC，也不依赖入口自报已停止。
export async function serveBridge(input, output, { driver, profile, signal } = {}) {
  const controller = new AbortController();
  let stopped = false;
  let queue = Promise.resolve();
  let queued = 0;
  const stop = () => { stopped = true; controller.abort(); };
  const onStop = () => stop();
  signal?.addEventListener('abort', onStop, { once: true });
  function send(v) {
    if (stopped) return Promise.resolve();
    if (queued >= 16) { stop(); return Promise.reject(new Error('bridge output unavailable')); }
    // 出站前按 oneOf 分支逐帧自查，形状不合不降级、不截断，直接进入统一停止。
    if (!validateOutputFrame(v)) { stop(); return Promise.reject(new Error('bridge output unavailable')); }
    const raw = Buffer.from(JSON.stringify(v));
    if (raw.length > MAX_FRAME) { stop(); return Promise.reject(new Error('bridge output unavailable')); }
    queued++;
    const next = queue.then(() => new Promise((resolve, reject) => {
      output.write(Buffer.concat([raw, Buffer.from('\n')]), err => err ? reject(err) : resolve());
    }));
    queue = next.finally(() => { queued--; });
    return queue;
  }
  try {
    // 描述不合法、部署未锁定或预检未通过时不发任何帧，也不启动 Harness。
    let description;
    try { description = await readDescription(input); } catch { return false; }
    if (!validStart(description) || !validProfile(profile) ||
        !refEq(description.runtime_profile_ref, profile.runtime_profile_ref) ||
        typeof driver?.check !== 'function' || typeof driver?.start !== 'function') return false;
    let verified = false;
    try { verified = await driver.check(structuredClone(profile)) === true; } catch { /* no driver details leave the bridge */ }
    if (!verified || stopped) return false;
    const keyValue = description.run_key;
    let sequence = 0;
    const emit = async kind => {
      if (stopped || controller.signal.aborted || !Object.hasOwn(summaries, kind) ||
          (sequence === 0 ? kind !== 'READY' : kind === 'READY')) throw new Error('unknown bridge event');
      sequence++;
      await send(eventFrame(keyValue, sequence, kind));
    };
    let raw;
    try { raw = await driver.start(description, { signal: controller.signal, emit }); }
    catch { /* A transport/driver error does not prove a business terminal outcome. */ }
    // 未收到运行时停止信号时，入口自报停止不构成停止证据，按未知态失败关闭。
    if (raw?.state === 'STOPPED' && !controller.signal.aborted) raw = null;
    await send(resultFrame(keyValue, raw));
    stop();
    await queue;
    return true;
  } finally {
    stop();
    signal?.removeEventListener('abort', onStop);
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  // 无部署配置/受管权威端口时仍拒绝本次描述，不回退桌面或供应商直连。
  let deployment = {};
  if (process.env.HARNESS_WORKER_DRIVER_CONFIG) {
    try {
      const { loadDeploymentDriver } = await import('./sdk-driver.mjs');
      deployment = await loadDeploymentDriver(process.env.HARNESS_WORKER_DRIVER_CONFIG);
    } catch { /* Configuration errors are not emitted on stdout or stderr. */ }
  }
  const stopper = new AbortController();
  // 可信运行时的停止信号由入口尽力用于关闭 SDK/Harness，停止证据仍以运行时为准。
  process.once('SIGTERM', () => stopper.abort());
  process.once('SIGINT', () => stopper.abort());
  const accepted = await serveBridge(process.stdin, process.stdout, { ...deployment, signal: stopper.signal })
    .catch(() => false);
  if (!accepted) process.exitCode = 1;
}
