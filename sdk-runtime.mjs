import { readFile, readdir, stat, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { isAbsolute, join } from 'node:path';
import { pathToFileURL } from 'node:url';

// 唯一目标契约档与冻结版本；latest 或任何浮动标签都不属于锁版登记。
export const TARGET_CONTRACT = 'P0_BG_TARGET_V1';
export const SCHEMA_VERSION = 1;
export const CONFIG_VERSION_ID = 'v2';
export const SDK_VERSION = '0.3.0-rc.4';
export const isFrozenVersion = v => v === SDK_VERSION;

async function checkManifest(path, name) {
  const manifest = JSON.parse(await readFile(path, 'utf8'));
  if (manifest.name !== name || !isFrozenVersion(manifest.version)) throw new Error('unsupported Harness SDK package');
}

// The deployed SDK directory is trusted configuration, never resolved from a task.
export async function loadSdk(sdkRoot) {
  if (!isAbsolute(sdkRoot)) throw new Error('SDK root must be absolute');
  const clientManifest = join(sdkRoot, 'package.json');
  await checkManifest(clientManifest, '@deepseek-ai/dsh-sdk-client');
  const dshManifest = createRequire(clientManifest).resolve('@deepseek-ai/dsh/package.json');
  await checkManifest(dshManifest, '@deepseek-ai/dsh');
  await checkManifest(createRequire(dshManifest).resolve('@deepseek-ai/dsh-sdk-minimal/package.json'), '@deepseek-ai/dsh-sdk-minimal');
  return import(pathToFileURL(join(sdkRoot, 'lib/index.js')).href);
}

// A caller-owned newly created, private runtime directory is distinct from any task workspace.
// The optional adapter module and its config are deployment-owned trusted code/config, not task data.
// No provider credentials, endpoint overrides, arbitrary patches or ambient environment are accepted.
export async function managedSdkOptions({ runtimeDir, systemInstruction, roleInstruction, adapterPath, adapterConfig }) {
  if (!isAbsolute(runtimeDir) || typeof systemInstruction !== 'string' || !systemInstruction.trim() ||
      (roleInstruction != null && (typeof roleInstruction !== 'string' || !roleInstruction.trim())) ||
      (adapterPath !== undefined && !isAbsolute(adapterPath))) throw new Error('invalid managed SDK configuration');
  const dir = await stat(runtimeDir);
  if (!dir.isDirectory() || (dir.mode & 0o077) !== 0 || (await readdir(runtimeDir)).length !== 0) {
    throw new Error('SDK runtime directory must be private and empty');
  }
  const patch = [
    // Default model adapter and ancillary account integrations cannot bypass a governed adapter.
    { id: 'llm-deepseek', disabled: true },
    { id: 'deepseek-llm-api-extensions', disabled: true },
    { id: 'deepseek-auth', disabled: true },
    { id: 'session-log-deepseek', disabled: true },
    { id: 'plugin-package-inventory-deepseek', disabled: true },
    // Defense in depth: remove the tool producers and filter both model schemas and dispatch.
    { id: 'tool-fs', disabled: true },
    { id: 'persistent-bash', disabled: true },
    { id: 'persistent-pwsh', disabled: true },
    { id: 'terminal-bash', disabled: true },
    { id: 'terminal-pwsh', disabled: true },
    { id: 'mcp-resources', disabled: true },
    { id: 'pty', disabled: true },
    { id: 'subprocess', disabled: true },
    { id: 'sandbox-policy', disabled: true },
    // The governed adapter owns invocation identity and admission; never transparently retry an unknown send.
    { id: 'llm-retry', disabled: true },
    { id: 'tool-registry-native', config: { allow: [] } },
    { id: 'system-prompt', config: {
      includeHarnessIdentity: false,
      includeRuntimeContext: false,
      personaPrefix: [systemInstruction, roleInstruction].filter(value => value != null).join('\n\n'),
    } },
  ];
  if (adapterPath !== undefined) patch.push({ insert: [{
    id: 'managed-llm-adapter', name: adapterPath, config: adapterConfig ?? {},
  }] });
  const patchPath = join(runtimeDir, 'managed.patch.yml');
  // JSON is valid YAML and preserves instructions as inert strings (including apparent YAML tags).
  await writeFile(patchPath, JSON.stringify(patch), { flag: 'wx', mode: 0o600 });
  return {
    profile: 'sdk-minimal', patches: [patchPath], processCwd: runtimeDir, dshHome: runtimeDir,
    env: { HOME: runtimeDir, XDG_CONFIG_HOME: runtimeDir, XDG_DATA_HOME: runtimeDir,
      XDG_CACHE_HOME: runtimeDir, TMPDIR: runtimeDir, TMP: runtimeDir, TEMP: runtimeDir,
      PATH: '/usr/bin:/bin', DO_NOT_TRACK: '1', TZ: 'UTC' },
    initializeTimeoutMs: 15000, requestTimeoutMs: 5000, shutdownTimeoutMs: 1000,
    disposeEofGraceMs: 2000, disposeGraceMs: 2500,
  };
}
