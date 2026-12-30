import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, realpath, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { loadSdk, managedSdkOptions } from './sdk-runtime.mjs';
import { createSdkDriver } from './sdk-driver.mjs';

// This test file also acts as the wire fixture child. No SDK or model is loaded in that child.
if (process.env.WB_HARNESS_WIRE_FIXTURE === '1' && process.argv[2] === '--profile') {
  for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
    const { id, method, params } = JSON.parse(line);
    const reply = { jsonrpc: '2.0', id };
    if (method === 'initialize') {
      reply.result = { serverInfo: { name: 'wire-fixture', version: '1' } };
    } else if (method === 'session/prompt') {
      assert.deepEqual(params, { sessionId: 'probe-session', contentBlocks: [{ type: 'text', text: '/probe as literal user text' }] });
      reply.result = { messageId: 'literal-user-message' };
    } else {
      reply.error = { code: -32601, message: `unexpected probe route: ${method}` };
    }
    process.stdout.write(`${JSON.stringify(reply)}\n`);
  }
} else {
  const sdkRoot = process.env.HARNESS_PROBE_SDK_ROOT;
  const skip = sdkRoot ? false : 'set HARNESS_PROBE_SDK_ROOT to an installed SDK package directory';
  const registry = () => loadSdk(sdkRoot);

  test('installed SDK sends slash-looking user text only through session/prompt', { skip }, async () => {
    const { DeepSeekHarness } = await registry();
    const harness = new DeepSeekHarness({
      dshBin: fileURLToPath(import.meta.url), profile: 'wire-probe', env: { WB_HARNESS_WIRE_FIXTURE: '1' },
      initializeTimeoutMs: 3000, requestTimeoutMs: 3000, shutdownTimeoutMs: 500,
      disposeEofGraceMs: 500, disposeGraceMs: 500,
    });
    try {
      await harness.start();
      const content = [{ type: 'text', text: '/probe as literal user text' }];
      const reply = await harness.client.prompt('probe-session', content);
      assert.equal(reply, 'literal-user-message');
      await assert.rejects(harness.session('probe-session').run(content), /unexpected probe route: session\/query/);
    } finally { await harness.close(); }
  });

  // SDK gate probes, not production acceptance: real pinned runtime, fake model, no provider/network calls.
  test('managed real SDK prompt separates trusted instructions and denies default tools offline', { skip, timeout: 30000 }, async t => {
    const { client, runtimeDir, workspaceDir, capturePath, systemInstruction, roleInstruction } = await fixture(t, sdkRoot, 'complete');
    const sessionId = 'normal-probe';
    const subscription = client.subscribeSessionTree(sessionId);
    try {
      await initialize(client, workspaceDir);
      const user = '/probe as literal user text';
      const receipt = await client.prompt(sessionId, [{ type: 'text', text: user }]);
      assert.ok(receipt.length > 0);
      const events = [];
      for (;;) {
        const notice = await bounded(subscription.next());
        if (notice.method === 'session.event') {
          events.push(notice.params.event);
          if (notice.params.event.type === 'turn/end') break;
        }
      }
      const captures = await readCaptures(capturePath);
      assert.equal(captures.length, 2, 'the fake model received a tool denial follow-up and completed');
      for (const request of captures) {
        assert.equal(request.provider, 'dashu-governed');
        assert.equal(request.model, 'fake-model');
        assert.deepEqual(request.tools, [], 'no model-visible tools');
        assert.deepEqual(request.inherited, [], 'no inherited credentials, proxy or SDK settings');
        assert.equal(request.cwd, runtimeDir);
        assert.equal(request.home, runtimeDir);
        assert.equal(request.dshHome, runtimeDir);
        const system = request.messages.filter(m => m.role === 'system');
        assert.equal(system.length, 1);
        assert.ok(JSON.stringify(system).includes(systemInstruction));
        assert.ok(JSON.stringify(system).includes(roleInstruction));
        assert.ok(!JSON.stringify(system).includes(user));
        const users = JSON.stringify(request.messages.filter(m => m.role === 'user'));
        assert.ok(users.includes(user));
        assert.ok(!users.includes(systemInstruction) && !users.includes(roleInstruction));
        assert.ok(!JSON.stringify(request.messages).includes('host-workspace-poison'));
      }
      const denied = events.filter(e => e.type === 'tool/result');
      assert.equal(denied.length, 3);
      for (const event of denied) assert.match(JSON.stringify(event), /unknown tool|not found|not available|not registered/i);
      assert.ok(events.some(e => e.type === 'assistant/message' && JSON.stringify(e).includes('offline probe complete')));
      assert.equal(events.at(-1).data.reason.kind, 'completed');
      // A broken registry/patch must not have executed even the harmless test command.
      await assert.rejects(readFile(join(workspaceDir, 'probe-tool-executed')), { code: 'ENOENT' });
      await assert.rejects(readFile(join(runtimeDir, 'probe-tool-executed')), { code: 'ENOENT' });
    } finally {
      subscription.close();
      await client.close();
    }
  });

  test('managed real SDK closes and reaps its child during an active offline model stream', { skip, timeout: 30000 }, async t => {
    const { client, workspaceDir, capturePath } = await fixture(t, sdkRoot, 'active');
    let exit;
    try {
      client.start();
      // Pinned-SDK test instrumentation only; production relies on close()'s public contract.
      const child = Reflect.get(client, 'child');
      assert.ok(child?.pid, 'SDK spawned an actual runtime child');
      exit = once(child, 'exit');
      await initialize(client, workspaceDir);
      await client.prompt('active-probe', [{ type: 'text', text: 'keep running until cancelled' }]);
      const capture = await waitForCapture(capturePath);
      assert.equal(capture.call, 1, 'real adapter has begun an in-flight model call');
      assert.equal(child.exitCode, null);
      assert.equal(child.signalCode, null);
      await assert.rejects(client.request('session/cancel', { sessionId: 'active-probe' }), /unknown|unsupported|not found/i);
      // rc.4 does not implement wire cancellation. Closing the owned runtime is the stop operation.
      await client.close();
      assert.ok(child.exitCode !== null || child.signalCode !== null, 'close confirms actual exit');
      const [code, signal] = await exit;
      assert.ok(Number.isInteger(code) || typeof signal === 'string');
      await assert.rejects(client.request('initialize', {}), /closed/i);
    } finally { await client.close(); }
  });

  test('real SDK driver commits only after a completed literal prompt and admission closure', { skip, timeout: 30000 }, async t => {
    const f = await driverFixture(t, sdkRoot, 'success');
    assert.equal(await f.driver.check(f.profile), true);
    const result = await f.driver.start(f.params, { signal: t.signal, emit: async kind => f.steps.push(kind) });
    assert.equal(result.state, 'COMPLETED');
    assert.deepEqual(f.steps, ['prepare', 'READY', 'PROGRESS', 'closeAdmission', 'finalize']);
    const captures = await readCaptures(f.capturePath);
    assert.equal(captures.length, 1);
    assert.ok(JSON.stringify(captures[0].messages.filter(m => m.role === 'user')).includes(f.params.user_instruction));
    assert.deepEqual(captures[0].tools, []);
    assert.deepEqual(await readdir(f.root), []);
    assert.equal((await f.driver.start(f.params, { signal: t.signal, emit: async () => {} })).state, 'UNKNOWN');
  });

  test('real SDK driver closes active execution before asking authority for stop evidence', { skip, timeout: 30000 }, async t => {
    for (const confirmAdmission of [true, false]) await t.test(`admission closed: ${confirmAdmission}`, async st => {
      const f = await driverFixture(st, sdkRoot, 'active', confirmAdmission);
      assert.equal(await f.driver.check(f.profile), true);
      const abort = new AbortController();
      const run = f.driver.start(f.params, { signal: abort.signal, emit: async kind => f.steps.push(kind) });
      try {
        await waitForCapture(f.capturePath);
      } finally { abort.abort(); }
      const result = await bounded(run, 15000);
      assert.equal(result.state, confirmAdmission ? 'STOPPED' : 'UNKNOWN');
      assert.deepEqual(f.steps, ['prepare', 'READY', 'closeAdmission', ...(confirmAdmission ? ['finalize'] : [])]);
      assert.ok((await readCaptures(f.capturePath)).some(record => record.aborted === true));
      assert.deepEqual(await readdir(f.root), []);
    });
  });
}

// Only this fixture vouches for the simulated receipts; production must supply actual authorities.
async function driverFixture(t, sdkRoot, mode, confirmAdmission = true) {
  const dir = await realpath(await mkdtemp(join(tmpdir(), 'wb-harness-driver-')));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = join(dir, 'attempts'), capturePath = join(dir, 'capture.jsonl');
  await mkdir(root, { mode: 0o700 });
  const steps = [], ref = id => ({ id, version_id: 'v1', digest: `sha256:${'a'.repeat(64)}` });
  const profile = { contract_profile: 'P0_BG_TARGET_V1', sdk_version: '0.3.0-rc.4',
    runtime_version: '0.3.0-rc.4', protocol_version: 1,
    runtime_profile_ref: ref('profile'), capabilities: ['instruction_layers', 'defaults_disabled', 'governed_tools', 'confirmed_stop'] };
  const params = { run_key: { task_id: 'task', attempt_id: 'attempt', claim_id: 'claim', epoch: 1 },
    system_instruction: 'Trusted platform', agent_role: { template_ref: ref('role'), rendered_instruction: 'Trusted role' },
    user_instruction: '/literal driver prompt', materials: [], skills: [], mcp_tools: [], builtin_tool_keys: [] };
  const driver = createSdkDriver({ sdkRoot, runtimeRoot: root,
    adapterPath: fileURLToPath(new URL('./sdk-probe-adapter.mjs', import.meta.url)), ports: {
      check: async p => p.sdk_version === profile.sdk_version,
      prepare: async p => {
        assert.deepEqual(p, params); steps.push('prepare');
        return { model: 'fake-model', adapterConfig: { sdkRoot, capturePath, mode, sensitiveKeys: [] } };
      },
      closeAdmission: async key => { assert.deepEqual(key, params.run_key); steps.push('closeAdmission'); return confirmAdmission; },
      finalize: async (key, outcome) => {
        assert.deepEqual(key, params.run_key); steps.push('finalize');
        assert.deepEqual(await readdir(root), []);
        assert.equal(outcome.state, mode === 'active' ? 'STOPPED' : 'COMPLETED');
        assert.equal(outcome.response, mode === 'active' ? undefined : 'offline probe complete');
        return { state: outcome.state, artifact_refs: mode === 'active' ? [] : [ref('artifact')],
          evidence_refs: [ref('evidence')], reason: mode === 'active' ? 'STOP_REQUESTED' : null };
      },
    },
  });
  return { driver, profile, params, steps, root, capturePath };
}

async function fixture(t, sdkRoot, mode) {
  const dir = await realpath(await mkdtemp(join(tmpdir(), 'wb-harness-sdk-probe-')));
  const runtimeDir = join(dir, 'runtime');
  const workspaceDir = join(dir, 'workspace');
  const hostDir = join(dir, 'host');
  const capturePath = join(dir, 'capture.jsonl');
  t.after(async () => { await rm(dir, { recursive: true, force: true }); });
  await Promise.all([runtimeDir, workspaceDir, hostDir].map(path => mkdir(path, { mode: 0o700 })));
  const sentinel = 'host-workspace-poison';
  const sensitiveKeys = ['DEEPSEEK_API_KEY', 'DEEPSEEK_BASE_URL', 'HTTPS_PROXY', 'HTTP_PROXY', 'ALL_PROXY',
    'DSH_SYSTEM_PROMPT', 'DSH_CONTEXT_WINDOW', 'NODE_OPTIONS', 'OPENAI_API_KEY'];
  const fakeEnv = Object.fromEntries(sensitiveKeys.map(key => [key, sentinel]));
  Object.assign(fakeEnv, { HOME: hostDir, DSH_HOME: hostDir, XDG_CONFIG_HOME: hostDir, NODE_OPTIONS: '--no-warnings' });
  const saved = Object.fromEntries(Object.keys(fakeEnv).map(key => [key, process.env[key]]));
  t.after(() => { for (const [key, value] of Object.entries(saved)) {
    if (value === undefined) delete process.env[key]; else process.env[key] = value;
  } });
  Object.assign(process.env, fakeEnv);
  await writeFile(join(hostDir, '.env'), `DSH_SYSTEM_PROMPT=${sentinel}\nDEEPSEEK_API_KEY=${sentinel}\n`);
  await writeFile(join(workspaceDir, '.env'), `DSH_SYSTEM_PROMPT=${sentinel}\nDEEPSEEK_API_KEY=${sentinel}\n`);
  await writeFile(join(workspaceDir, 'AGENTS.md'), sentinel);
  const systemInstruction = 'Trusted platform system instruction: !!js process.env';
  const roleInstruction = 'Trusted enterprise role instruction';
  const { HarnessClient } = await loadSdk(sdkRoot);
  const client = new HarnessClient(await managedSdkOptions({ runtimeDir, systemInstruction, roleInstruction,
    adapterPath: fileURLToPath(new URL('./sdk-probe-adapter.mjs', import.meta.url)),
    adapterConfig: { sdkRoot, capturePath, mode, sensitiveKeys },
  }));
  return { client, runtimeDir, workspaceDir, capturePath, systemInstruction, roleInstruction };
}

async function initialize(client, cwd) {
  const hello = await client.initialize({ cwd, provider: 'dashu-governed', model: 'fake-model' });
  // The server protocol version is distinct from the package version locked by loadSdk().
  assert.deepEqual(hello.serverInfo, { name: 'deepseek-harness-sdk-runtime', version: '0.0.1' });
}

async function bounded(promise, ms = 10000) {
  const signal = new AbortController();
  try { return await Promise.race([promise, delay(ms, undefined, { signal: signal.signal }).then(() => { throw new Error('SDK notification did not arrive'); })]); }
  finally { signal.abort(); }
}

async function readCaptures(path) {
  return (await readFile(path, 'utf8')).trim().split('\n').map(line => JSON.parse(line));
}

async function waitForCapture(path) {
  const until = Date.now() + 10000;
  while (Date.now() < until) {
    try { return (await readCaptures(path))[0]; }
    catch (error) { if (error.code !== 'ENOENT') throw error; }
    await delay(25);
  }
  throw new Error('offline adapter did not start');
}
