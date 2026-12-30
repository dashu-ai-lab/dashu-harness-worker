import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { MAX_INPUT_BYTES, SCHEMA_FIELDS, validateInputDescription } from './input-schema.mjs';

const fixturePath = join(fileURLToPath(new URL('..', import.meta.url)), 'dashu-document',
  '03-接口协议', '02-服务 API 分册', 'harness-worker-input-v1.fixtures.json');
const fixtures = JSON.parse(await readFile(fixturePath, 'utf8'));

function applyPatch(v, segments, op, value) {
  if (!segments.length) return value;
  const [head, ...rest] = segments;
  if (Array.isArray(v)) {
    const index = Number(head);
    assert.ok(Number.isInteger(index) && index >= 0 && index <= v.length);
    if (!rest.length) {
      if (op === 'remove') return [...v.slice(0, index), ...v.slice(index + 1)];
      if (op === 'add') return [...v.slice(0, index), value, ...v.slice(index)];
      assert.equal(op, 'replace');
      assert.ok(index < v.length);
      return v.map((item, i) => i === index ? value : item);
    }
    assert.ok(index < v.length);
    return v.map((item, i) => i === index ? applyPatch(item, rest, op, value) : item);
  }
  assert.ok(v !== null && typeof v === 'object');
  if (!rest.length) {
    const next = { ...v };
    if (op === 'remove') delete next[head];
    else next[head] = value;
    return next;
  }
  assert.ok(Object.hasOwn(v, head));
  return { ...v, [head]: applyPatch(v[head], rest, op, value) };
}

function describe(base, patch) {
  return JSON.stringify(patch.reduce((v, op) => applyPatch(v,
    op.path.slice(1).split('/'), op.op, op.value), base));
}

test('13 必填字段与权威夹具登记一致', () => {
  assert.equal(SCHEMA_FIELDS.length, 13);
  assert.equal(fixtures.cases.length, 13);
  assert.deepEqual(Object.keys(fixtures.base).sort(), [...SCHEMA_FIELDS].sort());
});

test('输入 Schema V1 的 13 个权威夹具', async t => {
  let valid = 0, invalid = 0;
  await Promise.all(fixtures.cases.map(tc => t.test(tc.name, () => {
    const text = describe(fixtures.base, tc.patch);
    if (tc.valid) {
      assert.doesNotThrow(() => validateInputDescription(text, { p0: tc.profile === 'P0' }));
      valid++;
    } else {
      assert.throws(() => validateInputDescription(text, { p0: tc.profile === 'P0' }));
      invalid++;
    }
  })));
  assert.equal(valid, 3);
  assert.equal(invalid, 10);
});

test('入口拒绝重复键、尾随第二对象、非整数纪元与超限字节', () => {
  const base = describe(fixtures.base, []);
  for (const [name, text] of [
    ['重复键', base.replace('"schema_version":1', '"schema_version":1,"schema_version":1')],
    ['尾随第二对象', `${base} ${base}`],
    ['非整数纪元', base.replace('"epoch":1', '"epoch":1.5')],
    ['未知字段', base.replace('{', '{"token":"dummy",')],
    ['超限字节', 'x'.repeat(MAX_INPUT_BYTES + 1)],
  ]) {
    assert.throws(() => validateInputDescription(text), undefined, name);
  }
});
