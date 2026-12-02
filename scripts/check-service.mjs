// Run explicitly in a logged-in user session. Only the uniquely named fixture services are stopped.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { openDevelopment } from '../src/config.mjs';
import { Inbox, SubscriptionStore } from '../src/index.mjs';

const root = await mkdtemp(join(tmpdir(), 'event-runtime-service-'));
const state = join(root, 'state with spaces');
const name = 'check-' + randomUUID().slice(0, 12);
const service = fileURLToPath(new URL('../bin/subscription-service.mjs', import.meta.url));
function manage(action, ...extra) {
  const stdout = execFileSync(process.execPath, [service, action, '--name', name, ...extra],
    {encoding: 'utf8', timeout: 60000});
  return JSON.parse(stdout);
}

async function waitFor(check) {
  const end = Date.now() + 45000;
  while (Date.now() < end) {
    if (await check()) return;
    await delay(250);
  }
  throw Error('service_check_timed_out');
}

try {
  manage('install', '--state', state);
  const dev = openDevelopment(state);
  const config = manage('mcp-config');
  const [server] = Object.values(config.mcpServers);
  const input = [
    {id: 1, method: 'initialize', params: {protocolVersion: '2025-11-25', capabilities: {},
      clientInfo: {name: 'service-check', version: '1'}}},
    {method: 'notifications/initialized'},
    {id: 2, method: 'tools/call', params: {name: 'subscribe_ready', arguments: {
      source_id: 'json', consumer_id: 'worker', request_id: 'recovery', interval_ms: 200,
      predicate: {path: '/phase', equals: 'ready'},
    }}},
  ].map(message => JSON.stringify({jsonrpc: '2.0', ...message})).join('\n') + '\n';
  const replies = execFileSync(server.command, server.args, {input, encoding: 'utf8', timeout: 15000})
    .trim().split('\n').map(line => JSON.parse(line));
  const subscription = replies.find(message => message.id === 2)?.result?.structuredContent;
  assert.equal(subscription?.state, 'active');
  assert.equal(subscription.sequence, 0);

  // Only the worker in this fresh fixture namespace may be signalled.
  const heartbeat = async () => JSON.parse(await readFile(join(state, 'worker.json'), 'utf8'));
  const first = await heartbeat();
  assert.equal(first.namespace, dev.namespace);
  assert.ok(Number.isSafeInteger(first.pid) && first.pid > 1 && first.expires > Date.now());
  process.kill(first.pid, 'SIGKILL');
  const pending = join(state, 'sample.next');
  await writeFile(pending, '{"phase":"ready"}', {flag: 'wx', mode: 0o600});
  await rename(pending, dev.fixture);
  await waitFor(async () => (await heartbeat()).pid !== first.pid);
  const store = new SubscriptionStore(dev.runtimeDb);
  const inbox = new Inbox(dev.inboxDb);
  try {
    await waitFor(() => store.get(subscription.subscription_id).delivery.accepted === 1 && inbox.summary(dev.consumerId).done === 1);
    assert.equal(store.get(subscription.subscription_id).sequence, 1);
  } finally { inbox.close(); store.close(); }
  manage('install', '--state', state);
  assert.ok(manage('status').ok);
  assert.equal(openDevelopment(state).namespace, dev.namespace);
  const restored = new SubscriptionStore(dev.runtimeDb);
  const retained = new Inbox(dev.inboxDb);
  try {
    assert.deepEqual(restored.get(subscription.subscription_id).delivery, {pending: 0, running: 0, accepted: 1, dead: 0});
    assert.equal(retained.summary(dev.consumerId).done, 1);
  } finally { retained.close(); restored.close(); }
  console.log(JSON.stringify({restarted: true, accepted: 1, processed: 1, statePreserved: true}));
} finally {
  // Retain the fixture if manager cleanup fails so its definitions can still be recovered.
  manage('uninstall');
  await rm(root, {recursive: true, force: true});
}
