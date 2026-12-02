import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { initDevelopment, openDevelopment } from '../src/config.mjs';
import { loadOperatorAdapter, openAdapterRole } from '../src/adapter.mjs';
import { SubscriptionRuntime } from '../src/runtime.mjs';
import { SubscriptionStore } from '../src/store.mjs';

const run = promisify(execFile);
const cli = fileURLToPath(new URL('../bin/subscription.mjs', import.meta.url));

async function setup(t, moduleText) {
  const root = await mkdtemp(join(tmpdir(), 'subscription-adapter-test-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const directory = join(root, 'state');
  initDevelopment(directory);
  const modulePath = join(root, 'operator.mjs');
  await writeFile(modulePath, moduleText);
  await writeFile(join(directory, 'adapter.json'), JSON.stringify({module: modulePath}));
  return {root, directory, dev: openDevelopment(directory)};
}

test('trusted opt-in module registers sources in both roles and reader failures remain sanitized', async t => {
  const h = await setup(t, `
    export const sources = new Map([
      ['broken-plugin', async () => { throw new Error('private exception marker'); }],
      ['push-plugin', null],
    ]);
    export async function openRole({role}) { return {roleState: role}; }
  `);
  const adapter = await loadOperatorAdapter(h.directory);
  assert.deepEqual([...adapter.sources.keys()], ['broken-plugin', 'push-plugin']);
  assert.equal((await openAdapterRole(adapter, 'serve', h.directory)).roleState, 'serve');
  assert.equal((await openAdapterRole(adapter, 'worker', h.directory)).roleState, 'worker');

  const store = new SubscriptionStore(h.dev.runtimeDb);
  const runtime = new SubscriptionRuntime({store, sources: new Map([...h.dev.sources, ...adapter.sources]), routes: h.dev.routes});
  try {
    const result = await runtime.create('changes', {source_id: 'broken-plugin', consumer_id: 'worker', request_id: 'failure'});
    assert.equal(result.coverage, 'failed');
    assert.equal(result.code, 'source_error');
    assert.equal(JSON.stringify(result).includes('private exception marker'), false);
  } finally {
    await runtime.stop();
    store.close();
  }
});

test('adapter descriptors require an absolute module path and adapter roles reject invalid lifecycle state', async t => {
  const h = await setup(t, 'export const sources = new Map();');
  await writeFile(join(h.directory, 'adapter.json'), '{"module":"relative.mjs"}');
  await assert.rejects(loadOperatorAdapter(h.directory), /invalid_adapter/);

  await writeFile(join(h.directory, 'adapter.json'), JSON.stringify({module: join(h.root, 'operator.mjs')}));
  const adapter = await loadOperatorAdapter(h.directory);
  assert.equal(await openAdapterRole(adapter, 'receive', h.directory), null);
  await assert.rejects(openAdapterRole({...adapter, openRole: async () => ({store: {}})}, 'receive', h.directory), /invalid_adapter/);
});

test('worker collector rejection exits with a static failure and closes role state', async t => {
  const h = await setup(t, `
    import {writeFileSync} from 'node:fs';
    export async function openRole() {
      return {close() { writeFileSync(process.env.CLOSE_MARKER, 'closed'); }};
    }
    export async function runWorker() { throw new Error('private collector failure'); }
  `);
  const marker = join(h.root, 'closed.txt');
  await assert.rejects(run(process.execPath, ['--no-warnings', cli, 'worker', h.directory], {
    env: {CLOSE_MARKER: marker}, timeout: 5000,
  }), error => error.code === 1 && error.stderr.trim() === 'adapter_worker_failed');
  assert.equal(await (await import('node:fs/promises')).readFile(marker, 'utf8'), 'closed');
});

test('worker collector that returns before shutdown reports its own static failure', async t => {
  const h = await setup(t, 'export async function runWorker() {}');
  await assert.rejects(run(process.execPath, ['--no-warnings', cli, 'worker', h.directory], {
    env: {}, timeout: 5000,
  }), error => error.code === 1 && error.stderr.trim() === 'adapter_worker_stopped');
});

test('CLI poll adapter delivers a signed event to its custom inbox handler', async t => {
  const h = await setup(t, `
    import {writeFile} from 'node:fs/promises';
    import {join} from 'node:path';
    export const sources = new Map([['plugin-ready', async ({mode}) => ({
      version: 1, contract: mode === 'until' ? 'durable_ready' : 'observe_change',
      coverage: 'complete', authority: 'authoritative', cursor: 'ready', value: {phase: 'ready'},
    })]]);
    export async function handleInbox(event, {directory}) {
      await writeFile(join(directory, 'handled.json'), JSON.stringify({event_id: event.event_id, kind: event.kind}));
    }
  `);
  const receiver = spawn(process.execPath, [cli, 'receive', h.directory], {env: {}, stdio: ['ignore', 'pipe', 'pipe']});
  t.after(() => receiver.kill('SIGTERM'));
  let receiverOutput = '';
  let receiverError = '';
  receiver.stdout.on('data', chunk => { receiverOutput += chunk.toString(); });
  receiver.stderr.on('data', chunk => { receiverError += chunk.toString(); });
  const listening = await new Promise(resolve => {
    const timeout = setTimeout(() => resolve(false), 3000);
    const check = () => {
      if (receiverOutput.includes('"state":"listening"')) { clearTimeout(timeout); resolve(true); }
    };
    receiver.stdout.on('data', check);
    receiver.once('close', () => { clearTimeout(timeout); resolve(false); });
  });
  if (!listening && receiverError.includes('local_access_denied')) {
    t.skip('sandbox does not permit the loopback listener required for this end-to-end check');
    return;
  }
  assert.ok(listening, receiverError || 'receiver_start_timeout');

  const messages = [
    {jsonrpc: '2.0', id: 1, method: 'initialize', params: {protocolVersion: '2025-11-25', capabilities: {},
      clientInfo: {name: 'adapter-fixture', version: '1'}}},
    {jsonrpc: '2.0', method: 'notifications/initialized'},
    {jsonrpc: '2.0', id: 2, method: 'tools/call', params: {name: 'subscribe_ready', arguments: {
      source_id: 'plugin-ready', consumer_id: 'worker', request_id: 'plugin-ready',
      predicate: {path: '/phase', equals: 'ready'},
    }}},
  ];
  const serve = spawn(process.execPath, [cli, 'serve', h.directory], {env: {}, stdio: ['pipe', 'pipe', 'pipe']});
  serve.stdin.end(messages.map(item => JSON.stringify(item)).join('\n') + '\n');
  let serveOut = '';
  serve.stdout.on('data', chunk => { serveOut += chunk.toString(); });
  let serveErr = '';
  serve.stderr.on('data', chunk => { serveErr += chunk.toString(); });
  const [serveCode] = await once(serve, 'close');
  assert.equal(serveCode, 0, serveErr);
  assert.ok(serveOut.includes('"state":"ready"'), serveOut);

  const worker = spawn(process.execPath, [cli, 'worker', h.directory], {env: {}, stdio: ['ignore', 'pipe', 'pipe']});
  t.after(() => worker.kill('SIGTERM'));
  const deadline = Date.now() + 5000;
  let handled;
  while (Date.now() < deadline) {
    try { handled = JSON.parse(await (await import('node:fs/promises')).readFile(join(h.directory, 'handled.json'), 'utf8')); break; }
    catch { await new Promise(resolve => setTimeout(resolve, 20)); }
  }
  assert.ok(handled, 'custom inbox handler did not run');
  assert.equal(handled.kind, 'ready');
  assert.match(handled.event_id, /^[0-9a-f-]{36}$/);
  worker.kill('SIGTERM');
  receiver.kill('SIGTERM');
  await Promise.all([once(worker, 'close'), once(receiver, 'close')]);
});
