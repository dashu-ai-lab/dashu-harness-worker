// Test-only provider: loaded by the real SDK in its isolated child. No HTTP or other provider I/O.
import { appendFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

export const name = 'offline-sdk-gate-adapter';
export const inject = ['llm'];

export async function apply(ctx, config) {
  const require = createRequire(join(config.sdkRoot, 'package.json'));
  const dshRequire = createRequire(require.resolve('@deepseek-ai/dsh/package.json'));
  const minimalRequire = createRequire(dshRequire.resolve('@deepseek-ai/dsh-sdk-minimal/package.json'));
  const { LlmAdapter } = await import(pathToFileURL(minimalRequire.resolve('@deepseek-ai/dsh-llm')).href);
  let calls = 0;
  class OfflineAdapter extends LlmAdapter {
    async resolveModel(provider, model) {
      return { provider, id: model, name: model, context: { contextWindow: 16384 }, inputModalities: ['text'] };
    }
    async *stream(options) {
      const call = ++calls;
      appendFileSync(config.capturePath, `${JSON.stringify({
        call, provider: options.provider, model: options.model, messages: options.messages,
        system: options.system, tools: options.tools ?? [], cwd: process.cwd(), home: process.env.HOME,
        dshHome: process.env.DSH_HOME,
        // Record only names, not values (the instrumented process must lack these sensitive settings).
        inherited: config.sensitiveKeys.filter(key => Object.hasOwn(process.env, key)),
      })}\n`, { mode: 0o600 });
      if (config.mode === 'active') {
        // A genuinely in-flight model stream that cannot complete on its own.
        await new Promise(resolve => {
          const keepAlive = setInterval(() => {}, 1000);
          const abort = () => { clearInterval(keepAlive); resolve(); };
          if (options.signal?.aborted) abort();
          else options.signal?.addEventListener('abort', abort, { once: true });
        });
        appendFileSync(config.capturePath, `${JSON.stringify({ aborted: true })}\n`);
        yield { type: 'finish', reason: { kind: 'aborted', failure: { code: 'ABORTED', message: 'offline stream cancelled' } } };
        return;
      }
      if (call === 1 && config.mode === 'complete') {
        // Deliberately ignore the empty advertised schema. The real registry/agent must reject these calls.
        const requests = [
          { type: 'tool-call', id: 'offline-bash', name: 'bash', arguments: JSON.stringify({ command: 'printf unsafe > probe-tool-executed' }) },
          { type: 'tool-call', id: 'offline-read-image', name: 'read_image', arguments: JSON.stringify({ path: 'nonexistent.png' }) },
          { type: 'tool-call', id: 'offline-pwsh', name: 'pwsh', arguments: JSON.stringify({ command: 'Write-Output unsafe' }) },
        ];
        for (const [index, block] of requests.entries()) {
          yield { type: 'block-start', index, blockType: 'tool-call' };
          yield { type: 'tool-call-delta', index, id: block.id, name: block.name, argumentsDelta: block.arguments };
          yield { type: 'block-end', index, block };
        }
        yield { type: 'finish', reason: { kind: 'tool-calls' } };
      } else {
        const block = { type: 'text', text: 'offline probe complete' };
        yield { type: 'block-start', index: 0, blockType: 'text' };
        yield { type: 'text-delta', index: 0, text: block.text };
        yield { type: 'block-end', index: 0, block };
        yield { type: 'finish', reason: { kind: 'stop' } };
      }
    }
  }
  ctx.llm.registerAdapter(['dashu-governed'], new OfflineAdapter());
}
