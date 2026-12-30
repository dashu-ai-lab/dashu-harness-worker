import { randomUUID } from 'node:crypto';
import { lstat, mkdtemp, readFile, realpath, rm } from 'node:fs/promises';
import { isAbsolute, join, normalize } from 'node:path';
import { pathToFileURL } from 'node:url';
import { loadSdk, managedSdkOptions, isFrozenVersion, SCHEMA_VERSION,
  TARGET_CONTRACT } from './sdk-runtime.mjs';

// 未知态按目标档的原因枚举输出，不把 SDK/端口诊断原文带入单向结果帧。
const unknown = () => ({ state: 'UNKNOWN', artifact_refs: [], evidence_refs: [], reason: 'OUTCOME_UNKNOWN' });
// 驱动输出形状固定为目标档的 4 条 if/then 原因枚举，不保留旧别名。
const stateReason = state => state === 'STOPPED' ? 'STOP_REQUESTED' :
  state === 'COMPLETED' ? null : 'RUNTIME_FAILED';
const provider = 'dashu-governed';
const wireIdentity = { name: 'deepseek-harness-sdk-runtime', version: '0.0.1' };
const allowedModel = /^[A-Za-z0-9_.:-]{1,128}$/;

async function trustedPath(path, directory = false) {
  if (typeof path !== 'string' || !isAbsolute(path) || normalize(path) !== path || await realpath(path) !== path) {
    throw new Error('invalid deployment path');
  }
  const st = await lstat(path);
  if (directory ? !st.isDirectory() || (st.mode & 0o077) !== 0 : !st.isFile() || (st.mode & 0o022) !== 0) {
    throw new Error('invalid deployment file permissions');
  }
  return path;
}

function abortable(signal, work) {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const onAbort = () => reject(new Error('execution stopped'));
    signal.addEventListener('abort', onAbort, { once: true });
    Promise.resolve().then(() => {
      signal.throwIfAborted();
      return work();
    }).then(resolve, reject).finally(() => signal.removeEventListener('abort', onAbort));
  });
}

function relevantNotification(sessionId, n) {
  if (n.params?.sessionId !== sessionId) return false;
  return n.method === 'session.status' || (n.method === 'session.event' &&
    ['agent/inbox/spliced', 'assistant/message', 'turn/end'].includes(n.params.event?.type));
}

// 仅承认本次 prompt 的入队回执及正常结束；idle、进程退出和中间文本都不是完成证明。
async function promptToCompletion(client, text, signal) {
  const sessionId = `session-${randomUUID().replaceAll('-', '')}`;
  const stream = client.subscribe(n => relevantNotification(sessionId, n));
  try {
    const messageId = await abortable(signal, () => client.prompt(sessionId, [{ type: 'text', text }]));
    let admitted = false, reason, response = '';
    for (;;) {
      const n = await abortable(signal, () => stream.next());
      if (n.method === 'session.status') {
        if (admitted && n.params.status === 'idle') {
          if (reason !== 'completed' || !response.trim()) throw new Error('unconfirmed completion');
          return response;
        }
        continue;
      }
      const { type, data } = n.params.event;
      if (type === 'agent/inbox/spliced' && data?.inserted?.some(m => m.id === messageId)) admitted = true;
      if (!admitted) continue;
      if (type === 'turn/end') reason = data?.reason?.kind;
      if (type === 'assistant/message') {
        const blocks = data?.message?.content;
        if (!Array.isArray(blocks) || blocks.some(b => b.type !== 'text' && b.type !== 'thinking')) {
          throw new Error('unexpected assistant content');
        }
        response = blocks.filter(b => b.type === 'text').map(b => {
          if (typeof b.text !== 'string') throw new Error('invalid assistant text');
          return b.text;
        }).join('');
        if (Buffer.byteLength(response) > 1024 * 1024) throw new Error('result limit exceeded');
      }
    }
  } finally { stream.close(); }
}

function supported(params) {
  // P0 only: P1 resources must wait for a separately verified capability implementation.
  return ['materials', 'skills', 'mcp_tools', 'builtin_tool_keys'].every(k =>
    Array.isArray(params[k]) && params[k].length === 0);
}

/**
 * P0 SDK driver. Only the deployment supplies the adapter and authority ports.
 * check: read-only verification of the exact profile and governed dependencies.
 * prepare: validate the immutable run fence; return the governed model and adapter configuration.
 * closeAdmission: prevent further physical sends for the original run fence, return boolean confirmation.
 * finalize: independently verify external receipts and commit output, or return UNKNOWN.
 * A successful SDK turn or close() by itself is never a business terminal result.
 */
export function createSdkDriver({ sdkRoot, runtimeRoot, adapterPath, ports }) {
  let sdk, checked = false, started = false;
  return {
    async check(profile) {
      if (checked || !isFrozenVersion(profile.sdk_version) || !isFrozenVersion(profile.runtime_version) ||
          profile.contract_profile !== TARGET_CONTRACT ||
          !['check', 'prepare', 'closeAdmission', 'finalize'].every(k => typeof ports?.[k] === 'function')) return false;
      await trustedPath(runtimeRoot, true);
      await trustedPath(adapterPath);
      sdk = await loadSdk(sdkRoot);
      checked = await ports.check(structuredClone(profile)) === true;
      return checked;
    },
    async start(params, { signal, emit }) {
      if (!checked || started || !supported(params) || signal.aborted) return unknown();
      started = true;
      let dir, client, admissionClosed = false, exited = false, response, state = 'UNKNOWN';
      try {
        dir = await mkdtemp(join(runtimeRoot, 'attempt-'));
        const plan = await ports.prepare(structuredClone(params), { signal });
        signal.throwIfAborted();
        if (!plan || !allowedModel.test(plan.model) || typeof plan.model !== 'string') throw new Error('model refused');
        const options = await managedSdkOptions({ runtimeDir: dir, systemInstruction: params.system_instruction,
          roleInstruction: params.agent_role?.rendered_instruction, adapterPath, adapterConfig: plan.adapterConfig });
        signal.throwIfAborted();
        client = new sdk.HarnessClient(options);
        const hello = await abortable(signal, () => client.initialize({ cwd: dir, provider, model: plan.model }));
        if (hello.serverInfo.name !== wireIdentity.name || hello.serverInfo.version !== wireIdentity.version) {
          throw new Error('runtime identity mismatch');
        }
        await emit('READY');
        response = await promptToCompletion(client, params.user_instruction, signal);
        await emit('PROGRESS');
        state = 'COMPLETED';
      } catch { /* Do not expose SDK, prompt, or authority error details. */ }
      finally {
        // Admission is closed first, even when launch or prompt RPC failed. The original fence is never replaced.
        try { admissionClosed = await ports.closeAdmission(params.run_key) === true; } catch { /* unknown */ }
        try { if (client) await client.close(); exited = true; } catch { /* unknown */ }
        if (dir && exited) {
          try { await rm(dir, { recursive: true, force: true }); } catch { exited = false; }
        }
      }
      if (!admissionClosed || !exited) return unknown();
      if (signal.aborted) { state = 'STOPPED'; response = undefined; }
      try {
        const result = await ports.finalize(params.run_key, { state, response });
        // 权威端口同样只准返回目标档的状态—原因组合，旧兼容形状不能作为降级路径。
        if (result?.state !== state || result.reason !== stateReason(state) ||
            state === 'UNKNOWN' || (state === 'COMPLETED' && signal.aborted)) return unknown();
        if (state === 'COMPLETED' && (!Array.isArray(result.artifact_refs) || !result.artifact_refs.length)) return unknown();
        return result;
      } catch { return unknown(); }
    },
  };
}

// 仅接受部署配置，不从任务、工作区或 SDK 自动发现中加载端口。
export async function loadDeploymentDriver(configPath) {
  if (!configPath) return {};
  await trustedPath(configPath);
  if ((await lstat(configPath)).size > 16 * 1024) throw new Error('driver config too large');
  const c = JSON.parse(await readFile(configPath, 'utf8'));
  const { contract_profile, runtime_profile_ref, protocol_version, sdk_version, runtime_version, capabilities,
    sdk_root, runtime_root, adapter_path, ports_module } = c;
  const profile = { contract_profile, runtime_profile_ref, protocol_version, sdk_version,
    runtime_version, capabilities };
  if (contract_profile !== TARGET_CONTRACT || protocol_version !== SCHEMA_VERSION ||
      !isFrozenVersion(sdk_version) || !isFrozenVersion(runtime_version)) return {};
  await trustedPath(ports_module);
  const { ports } = await import(pathToFileURL(ports_module).href);
  return { profile, driver: createSdkDriver({ sdkRoot: sdk_root, runtimeRoot: runtime_root, adapterPath: adapter_path, ports }) };
}
