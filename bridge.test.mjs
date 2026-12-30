import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PassThrough } from 'node:stream';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { serveBridge, summaries, validateOutputFrame } from './bridge.mjs';
import { loadDeploymentDriver } from './sdk-driver.mjs';

const ref = (id, version_id = 'v1') => ({ id, version_id, digest: `sha256:${'a'.repeat(64)}` });
const profile = {
  contract_profile: 'P0_BG_TARGET_V1',
  runtime_profile_ref: ref('runtime'), protocol_version: 1, sdk_version: 'fixture-sdk', runtime_version: 'fixture-runtime',
  capabilities: ['instruction_layers', 'defaults_disabled', 'governed_tools', 'confirmed_stop'],
};
const runKey = { task_id: 't', attempt_id: 'a', claim_id: 'c', epoch: 1 };
const params = {
  schema_version: 1,
  run_key: runKey, effective_config_ref: ref('config', 'v2'), runtime_profile_ref: profile.runtime_profile_ref,
  model_ref: ref('model'), system_instruction: 'platform', agent_role: {
    template_ref: ref('template'), rendered_instruction: 'reviewer',
  }, user_instruction: 'review this document', materials: [],
  skills: [{ resource_ref: ref('skill'), mount_handle: 'skill_mount' }],
  mcp_tools: [{ resource_ref: ref('mcp'), tool_keys: ['read'] }], builtin_tool_keys: [], workspace_handle: 'scratch',
};
const describe = v => `${typeof v === 'string' ? v : JSON.stringify(v)}\n`;
// 构造旧握手请求作为反例；测试源码不注册任何请求方法或关联 ID 的处理路径。
const handshake = describe({ jsonrpc: '2.0', id: 'hello', method: ['adapter', 'hello'].join('/'),
  params: { protocol_version: 1 } });
const result = (state, evidence_refs = [ref('evidence')]) => ({ state,
  artifact_refs: state === 'COMPLETED' ? [ref('artifact')] : [], evidence_refs, reason: null });

function fixture(t, driver, p = profile, signal) {
  const input = new PassThrough(), output = new PassThrough();
  const frames = [];
  let pending = '';
  output.setEncoding('utf8').on('data', chunk => {
    pending += chunk;
    const lines = pending.split('\n');
    pending = lines.pop();
    for (const line of lines) frames.push(JSON.parse(line));
    output.emit('frames');
  });
  const work = serveBridge(input, output, { driver, profile: p, signal }).catch(() => false);
  t.after(async () => { input.end(); await work; });
  return {
    write: v => input.write(v),
    end: () => input.end(),
    describe: v => input.end(describe(v)),
    work, frames,
    next: async predicate => {
      for (;;) {
        const found = frames.find(predicate);
        if (found) return found;
        await once(output, 'frames', { signal: AbortSignal.timeout(1000) });
      }
    },
  };
}

test('bridge sources register no request methods or correlation state', async () => {
  const methods = [['adapter', 'hello'], ['run', 'start'], ['run', 'cancel'], ['run', 'event']]
    .map(parts => parts.join('/'));
  for (const name of ['bridge.mjs', 'bridge.test.mjs',
    'internal/worker/bridgeruntime.go', 'internal/worker/bridgeruntime_test.go']) {
    const source = await readFile(fileURLToPath(new URL(`./${name}`, import.meta.url)), 'utf8');
    for (const method of methods) assert.ok(!source.includes(method), `${name} still registers ${method}`);
    const correlation = ['cancel', 'Accepted'].join('');
    assert.ok(!source.includes(correlation), `${name} still holds request correlation state`);
  }
});

test('production entry refuses a handshake request and any description without a governed driver', () => {
  const bridge = fileURLToPath(new URL('./bridge.mjs', import.meta.url));
  for (const [name, env, input] of [
    ['handshake', {}, handshake],
    ['invalid driver config', { HARNESS_WORKER_DRIVER_CONFIG: 'invalid-relative-config' }, handshake],
    ['valid description', {}, describe(params)],
  ]) {
    const run = spawnSync(process.execPath, [bridge], { input, encoding: 'utf8', timeout: 1000, env });
    assert.ifError(run.error);
    assert.equal(run.stdout, '', `${name}: entry must not emit frames or RPC replies`);
    assert.equal(run.stderr, '');
    assert.notEqual(run.status, 0, `${name}: entry must refuse the input`);
  }
});

test('locked SDK deployment entry accepts only verified profile and ports', {
  skip: !process.env.HARNESS_PROBE_SDK_ROOT,
}, async t => {
  const dir = await realpath(await mkdtemp(join(tmpdir(), 'wb-bridge-config-')));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const ports = join(dir, 'ports.mjs'), denied = join(dir, 'denied.mjs'), adapter = join(dir, 'adapter.mjs');
  // Only local preflight test ports. An actual run cannot complete; no SDK child or model is started by check.
  const portBody = 'prepare(){throw Error("not available")}, closeAdmission(){return false}, finalize(){return null}';
  await writeFile(ports, `export const ports={check(){return true},${portBody}}`, { mode: 0o600 });
  await writeFile(denied, `export const ports={check(){return false},${portBody}}`, { mode: 0o600 });
  await writeFile(adapter, 'throw Error("adapter must not load during preflight")', { mode: 0o600 });
  const configPath = join(dir, 'driver.json');
  const config = { ...profile, sdk_version: '0.3.0-rc.4', runtime_version: '0.3.0-rc.4',
    sdk_root: process.env.HARNESS_PROBE_SDK_ROOT, runtime_root: dir, adapter_path: adapter, ports_module: ports };
  const bridge = fileURLToPath(new URL('./bridge.mjs', import.meta.url));
  for (const [name, overrides, expected] of [
    ['valid locked profile', {}, true],
    ['wrong package version', { sdk_version: '0.3.0-rc.5' }, false],
    ['wrong runtime version', { runtime_version: '0.3.0-rc.5' }, false],
    ['missing capability', { capabilities: profile.capabilities.slice(1) }, false],
    ['unverified ports', { ports_module: denied }, false],
  ]) await t.test(name, async () => {
    await writeFile(configPath, JSON.stringify({ ...config, ...overrides }), { mode: 0o600 });
    const run = spawnSync(process.execPath, [bridge], {
      input: describe(params), encoding: 'utf8', timeout: 5000, env: { HARNESS_WORKER_DRIVER_CONFIG: configPath },
    });
    assert.ifError(run.error);
    assert.equal(run.stderr, '');
    const frames = run.stdout ? run.stdout.trim().split('\n').map(line => JSON.parse(line)) : [];
    if (expected) {
      assert.equal(frames.length, 1);
      assert.equal(frames[0].frame_type, 'RESULT');
      assert.equal(frames[0].state, 'UNKNOWN');
    } else {
      assert.deepEqual(frames, []);
      assert.notEqual(run.status, 0);
    }
  });
});

test('split description yields fixed EVENT frames and a single RESULT last frame', async t => {
  let calls = 0;
  const f = fixture(t, { check: async () => true, start: async (p, { emit }) => {
    calls++;
    assert.equal(p.system_instruction, 'platform');
    assert.equal(p.agent_role.rendered_instruction, 'reviewer');
    assert.equal(p.user_instruction, 'review this document');
    assert.deepEqual(p.mcp_tools[0].tool_keys, ['read']);
    await emit('READY');
    await emit('PROGRESS');
    await emit('ARTIFACT_OBSERVED');
    return result('COMPLETED');
  } });
  const raw = describe(params);
  f.write(raw.slice(0, 13));
  f.write(raw.slice(13));
  f.end();
  const ready = await f.next(r => r.frame_type === 'EVENT' && r.kind === 'READY');
  assert.equal(ready.sequence, 1);
  assert.deepEqual(ready.run_key, runKey);
  assert.equal(ready.summary, 'Execution prepared');
  assert.equal(await f.work, true);
  assert.deepEqual(f.frames.map(r => [r.frame_type, r.sequence ?? null]),
    [['EVENT', 1], ['EVENT', 2], ['EVENT', 3], ['RESULT', null]]);
  for (const frame of f.frames) assert.equal(validateOutputFrame(frame), true, '单帧必须通过 oneOf');
  assert.deepEqual(Object.keys(f.frames[0]).sort(),
    ['frame_type', 'kind', 'run_key', 'schema_version', 'sequence', 'summary']);
  const terminal = f.frames.at(-1);
  assert.deepEqual(terminal, { schema_version: 1, frame_type: 'RESULT', run_key: runKey,
    state: 'COMPLETED', artifact_refs: [ref('artifact')], evidence_refs: ['evidence'], reason: null });
  assert.equal(calls, 1);
});

test('output Schema oneOf branches reject state-reason mismatches and undefined fields', () => {
  const base = state => ({ schema_version: 1, frame_type: 'RESULT', run_key: runKey, state,
    artifact_refs: [], evidence_refs: ['evidence'], reason: null });
  for (const [state, reason] of [
    ['COMPLETED', null], ['FAILED', 'PREPARE_FAILED'], ['FAILED', 'RUNTIME_FAILED'],
    ['STOPPED', 'STOP_REQUESTED'], ['UNKNOWN', 'OUTCOME_UNKNOWN'],
  ]) assert.equal(validateOutputFrame({ ...base(state), reason }), true);
  for (const [name, frame] of [
    ['UNKNOWN with a failure reason', { ...base('UNKNOWN'), reason: 'PREPARE_FAILED' }],
    ['COMPLETED with a reason', { ...base('COMPLETED'), reason: 'RUNTIME_FAILED' }],
    ['STOPPED with a mismatched reason', { ...base('STOPPED'), reason: 'RUNTIME_FAILED' }],
    ['FAILED with null', base('FAILED')],
    ['unknown state', { ...base('UNKNOWN'), state: 'STOP_REQUESTED', reason: 'OUTCOME_UNKNOWN' }],
    ['extra field', { ...base('COMPLETED'), traceparent: 'trace-id' }],
    ['RPC-shaped frame', { jsonrpc: '2.0', id: 'run', result: base('COMPLETED') }],
    ['wrong version', { ...base('COMPLETED'), schema_version: 2 }],
    ['evidence with body', { ...base('COMPLETED'), evidence_refs: [ref('evidence')] }],
  ]) assert.equal(validateOutputFrame(frame), false, `${name} must not pass oneOf`);
  for (const [name, frame] of [
    ['unknown kind', { schema_version: 1, frame_type: 'EVENT', run_key: runKey, sequence: 1,
      kind: 'TRACE', summary: 'trace' }],
    ['raw summary', { schema_version: 1, frame_type: 'EVENT', run_key: runKey, sequence: 1,
      kind: 'READY', summary: 'raw runtime body' }],
    ['zero sequence', { schema_version: 1, frame_type: 'EVENT', run_key: runKey, sequence: 0,
      kind: 'READY', summary: 'Execution prepared' }],
    ['extra field', { schema_version: 1, frame_type: 'EVENT', run_key: runKey, sequence: 1,
      kind: 'READY', summary: 'Execution prepared', reason: null }],
  ]) assert.equal(validateOutputFrame(frame), false, `${name} must not pass oneOf`);
  assert.equal(validateOutputFrame({ schema_version: 1, frame_type: 'EVENT', run_key: runKey,
    sequence: 2, kind: 'PROGRESS', summary: 'Execution in progress', invocation_refs: ['invocation'],
    artifact_refs: [ref('artifact')] }), true, '两个可选引用字段均合法');
});

test('floating tags, version drift and legacy shapes never become a fallback', async t => {
  const dir = await realpath(await mkdtemp(join(tmpdir(), 'wb-bridge-version-')));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const configPath = join(dir, 'driver.json');
  const adapter = join(dir, 'adapter.mjs'), ports = join(dir, 'ports.mjs');
  await writeFile(adapter, '', { mode: 0o600 });
  await writeFile(ports, '', { mode: 0o600 });
  const frozen = { ...profile, sdk_version: '0.3.0-rc.4', runtime_version: '0.3.0-rc.4',
    runtime_root: dir, adapter_path: adapter, ports_module: ports };
  for (const [name, overrides] of [
    ['latest sdk', { sdk_version: 'latest' }],
    ['floating runtime', { runtime_version: '^0.3.0' }],
    ['legacy contract profile', { contract_profile: 'PILOT' }],
    ['wrong protocol version', { protocol_version: 2 }],
  ]) await t.test(name, async () => {
    await writeFile(configPath, JSON.stringify({ ...frozen, ...overrides }), { mode: 0o600 });
    assert.deepEqual(await loadDeploymentDriver(configPath), {}, '浮动标签或旧档位不得被装配');
  });
  for (const [name, mutate] of [
    ['unknown schema version', { schema_version: 2 }],
    ['old config version', { effective_config_ref: ref('config', 'v1') }],
  ]) await t.test(name, async st => {
    let calls = 0;
    const f = fixture(st, { check: async () => { calls++; }, start: async () => {} });
    f.describe({ ...params, ...mutate });
    assert.equal(await f.work, false);
    assert.deepEqual(f.frames, []);
    assert.equal(calls, 0);
  });
});

test('wrong-profile, extra fields, native tools and wrong epoch fail closed', async t => {
  for (const [name, mutate] of [
    ['wrong-profile', { runtime_profile_ref: ref('other') }],
    ['extra fields', { raw_mcp_url: 'forbidden' }],
    ['native tools', { builtin_tool_keys: ['shell'] }],
    ['wrong epoch', { run_key: { ...runKey, epoch: 0 } }],
  ]) await t.test(name, async st => {
    let calls = 0;
    const f = fixture(st, { check: async () => { calls++; }, start: async () => {} });
    f.describe({ ...params, ...mutate });
    assert.equal(await f.work, false);
    assert.deepEqual(f.frames, []);
    assert.equal(calls, 0);
  });
});

test('a handshake request is refused even when a governed driver is injected', async t => {
  let calls = 0;
  const f = fixture(t, { check: async () => { calls++; }, start: async () => { calls++; } });
  f.write(handshake);
  f.end();
  assert.equal(await f.work, false);
  assert.deepEqual(f.frames, []);
  assert.equal(calls, 0);
});

test('exception and unverified stop never produce a terminal fact or leak details', async t => {
  for (const [name, start] of [
    ['exception', async () => { throw new Error('private details'); }],
    ['no evidence', async () => result('COMPLETED', [])],
    ['unsolicited stop', async () => result('STOPPED')],
  ]) await t.test(name, async st => {
    const f = fixture(st, { check: async () => true, start });
    f.describe(params);
    assert.equal(await f.work, true);
    assert.deepEqual(f.frames, [{ schema_version: 1, frame_type: 'RESULT', run_key: runKey,
      state: 'UNKNOWN', artifact_refs: [], evidence_refs: [], reason: 'OUTCOME_UNKNOWN' }]);
  });
});

test('oversized and malformed input descriptions are refused before driver invocation', async t => {
  for (const [name, input] of [['oversized', Buffer.alloc(256 * 1024 + 1, 97)], ['invalid UTF-8', Buffer.from([255])]]) {
    await t.test(name, async st => {
      let calls = 0;
      const f = fixture(st, { check: async () => { calls++; }, start: async () => {} });
      f.write(input);
      f.end();
      assert.equal(await f.work, false);
      assert.deepEqual(f.frames, []);
      assert.equal(calls, 0);
    });
  }
});

test('fixed sanitized summaries have a single Go/Node registration', async () => {
  const readRepo = name => readFile(fileURLToPath(new URL(`./${name}`, import.meta.url)), 'utf8');
  const [model, runner, bridge] = await Promise.all([
    readRepo('internal/worker/model.go'), readRepo('internal/worker/runner.go'), readRepo('internal/worker/bridgeruntime.go'),
  ]);
  for (const [kind, text] of Object.entries(summaries)) {
    assert.ok(model.includes(`"${kind}": "${text}"`), `${kind} 未在领域登记固定摘要`);
  }
  assert.ok(!runner.includes('Execution prepared'), '运行循环仍维护第二份摘要');
  assert.ok(!bridge.includes('Execution prepared'), '桥接适配仍维护第二份摘要');
});

test('output frames never expose prompts, tools, reasoning, secrets or traceparent', async t => {
  const sensitive = ['Trusted platform system instruction', 'tool/result raw body',
    'internal reasoning chain', 'DEEPSEEK_API_KEY=secret-value',
    '00-0123456789abcdef0123456789abcdef', 'vendor raw response'];
  const f = fixture(t, { check: async () => true, start: async (_, { emit }) => {
    await emit('READY');
    throw new Error(sensitive.join(' | '));
  } });
  f.describe(params);
  assert.equal(await f.work, true);
  const text = JSON.stringify(f.frames);
  for (const item of sensitive) assert.ok(!text.includes(item), '敏感原文出现于单向输出帧');
  assert.equal(f.frames.at(-1).state, 'UNKNOWN');
  // 追踪元数据只用于诊断，不能替代描述字段，也不能参与授权判定。
  const traced = fixture(t, { check: async () => true, start: async () => {} });
  traced.describe({ ...params, traceparent: sensitive[4] });
  assert.equal(await traced.work, false);
  assert.deepEqual(traced.frames, []);
});

test('trusted runtime stop aborts the driver without a cancel request or self-reported result', async t => {
  const stopper = new AbortController();
  const f = fixture(t, { check: async () => true, start: async (_, { emit, signal }) => {
    await emit('READY');
    if (!signal.aborted) await once(signal, 'abort');
    return result('STOPPED');
  } }, profile, stopper.signal);
  f.describe(params);
  await f.next(r => r.frame_type === 'EVENT' && r.kind === 'READY');
  stopper.abort();
  assert.equal(await f.work, true);
  assert.deepEqual(f.frames.map(r => r.frame_type), ['EVENT']);
});
