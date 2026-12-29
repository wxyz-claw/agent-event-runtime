import assert from 'node:assert/strict';
import { createHmac, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { PassThrough } from 'node:stream';
import test from 'node:test';
import { SubscriptionRuntime, SubscriptionStore, validateEvent } from 'agent-event-runtime';
import { serveStdio as serveTools } from 'agent-event-runtime/mcp';
import {
  dispatcher, EventEngine, EventStore, observationSource, serveStdio as serveEvents,
} from 'agent-event-runtime/events-mcp';

const extension = 'io.modelcontextprotocol/events';
const clientInfo = { name: 'fixture', version: '1' };
const _meta = {
  'io.modelcontextprotocol/protocolVersion': '2026-07-28',
  'io.modelcontextprotocol/clientCapabilities': { extensions: { [extension]: {} } },
  'io.modelcontextprotocol/clientInfo': clientInfo,
};
const predicate = { path: '/phase', equals: 'ready' };
const read = async () => ({
  version: 1, contract: 'durable_ready', coverage: 'complete', authority: 'authoritative',
  cursor: 'build-7', value: { phase: 'ready' },
});

// Send one JSON-RPC request at a time through the public stdio endpoints.
function peer() {
  const input = new PassThrough();
  const output = new PassThrough();
  const lines = createInterface({ input: output });
  const write = message => input.write(JSON.stringify({ jsonrpc: '2.0', ...message }) + '\n');
  let id = 0;
  async function request(method, params = {}) {
    const reply = once(lines, 'line');
    write({ id: ++id, method, params });
    const [line] = await reply;
    const message = JSON.parse(line);
    assert.equal(message.jsonrpc, '2.0');
    assert.equal(message.id, id);
    return message;
  }
  return { input, output, write, request };
}

test('subscription tools expose v2 history and reject Events extension methods', async t => {
  const store = new SubscriptionStore(':memory:');
  const runtime = new SubscriptionRuntime({
    store, sources: new Map([['build', read]]), routes: new Map([['inbox', {}]]),
  });
  const client = peer();
  const server = serveTools(runtime, client);
  t.after(async () => {
    client.input.end();
    await server;
    client.output.end();
    await runtime.stop();
    store.close();
  });
  const init = await client.request('initialize', { clientInfo, capabilities: {}, protocolVersion: '2025-11-25' });
  assert.equal(init.result.protocolVersion, '2025-11-25');
  assert.deepEqual(init.result.capabilities, { tools: {} });
  client.write({ method: 'notifications/initialized' });
  for (const method of ['server/discover', 'events/list', 'events/subscribe', 'events/unsubscribe',
    'events/poll', 'events/stream']) {
    assert.equal((await client.request(method, { _meta })).error.code, -32601, method);
  }
  async function tool(name, args) {
    const { result } = await client.request('tools/call', { name, arguments: args });
    assert.equal(result.isError, false);
    return result.structuredContent;
  }
  const { subscription_id } = await tool('subscribe_ready', {
    source_id: 'build', consumer_id: 'inbox', request_id: 'first', predicate,
  });
  const page = await tool('read_events', { subscription_id, after_sequence: 0 });
  assert.equal(page.events.length, 1);
  const event = validateEvent(page.events[0]);
  assert.equal(event.subscription_id, subscription_id);
  assert.deepEqual([event.version, event.kind, event.sequence], [2, 'ready', 1]);
  assert.deepEqual((await tool('read_events', { subscription_id, after_sequence: 1 })).events, []);
});

test('embedded host offers a webhook dialect with observable differences from Events Beta', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'events-compat-'));
  const store = new EventStore(directory);
  const key = randomBytes(32);
  const posts = [];
  let now = Date.UTC(2026, 0, 1);
  let gone = true;
  const source = observationSource({
    id: 'build', scopeKey: 'project', scopes: ['sample'], pollMs: 60_000,
    contract: 'durable_ready', predicate, read, authorize: async () => {},
  });
  const engine = new EventEngine({
    store, owner: 'fixture', sources: [source], now: () => now,
    async post(url, headers, body) {
      const signed = [headers['webhook-id'], headers['webhook-timestamp'], body].join('.');
      const expected = 'v1,' + createHmac('sha256', key).update(signed).digest('base64');
      if (headers['webhook-signature'] !== expected) return { ok: false, status: 401 };
      const event = JSON.parse(body);
      posts.push({ url, headers, body, event });
      if (event.type === 'verification') {
        return { ok: true, status: 200, body: JSON.stringify({ challenge: event.challenge }) };
      }
      return gone ? { ok: false, status: 410 } : { ok: true, status: 202 };
    },
  });
  const client = peer();
  const stop = serveEvents({ ...client, dispatch: dispatcher(engine) });
  t.after(() => {
    stop();
    client.input.end();
    client.output.end();
    engine.pause();
    store.close();
    rmSync(directory, { recursive: true, force: true });
  });
  const call = (method, params) => client.request(method, { _meta, ...params });
  assert.equal((await client.request('server/discover')).error.code, -32602);
  const { result: discovery } = await call('server/discover');
  assert.deepEqual(discovery.supportedVersions, ['2026-07-28']);
  assert.deepEqual(discovery.capabilities.events, {});
  assert.equal(discovery.capabilities.extensions?.[extension], undefined);

  // Explicit dialect probes. An extension-only client must stop at discovery.
  const { result: catalog } = await call('events/list');
  const name = 'build.ready.created';
  const type = catalog.events.find(event => event.name === name);
  assert.deepEqual(type.delivery, ['webhook']);
  assert.deepEqual(type.inputSchema.required, ['project']);
  const scope = { name, arguments: { project: 'sample' } };
  for (const method of ['events/poll', 'events/stream']) {
    assert.equal((await call(method, scope)).error.code, -32601, method);
  }
  const url = 'https://receiver.example.test/hook';
  const delivery = { url, mode: 'webhook' };
  const params = { ...scope, ttlMs: 120_000, delivery: { ...delivery, secret: 'whsec_' + key.toString('base64') } };
  assert.equal((await call('events/subscribe', { ...params, name: 'missing' })).error.code, -32602);
  assert.equal((await call('events/subscribe', { ...params, cursor: 'build-7' })).error.code, -32602);
  const { result: grant } = await call('events/subscribe', { ...params, cursor: null });
  assert.ok(grant.id);
  assert.equal(Date.parse(grant.refreshBefore), now + params.ttlMs);
  assert.deepEqual([grant.cursor, grant.truncated], [null, false]);
  assert.equal(posts.length, 1);
  assert.equal(posts[0].event.type, 'verification');
  assert.match(posts[0].headers['webhook-id'], /^verification_/);
  await engine.tick();
  assert.equal(posts.length, 2);
  for (const post of posts) {
    assert.equal(post.url, url);
    assert.equal(post.headers['X-MCP-Subscription-Id'], grant.id);
    assert.equal(post.headers['webhook-timestamp'], String(now / 1000));
  }
  const { headers, event } = posts[1];
  assert.equal(event.name, name);
  assert.ok(event.eventId && Number.isFinite(Date.parse(event.timestamp)));
  assert.equal(event.cursor, null);
  assert.equal(event.data.project, 'sample');
  assert.ok(type.payloadSchema.required.every(field => Object.hasOwn(event.data, field)));
  assert.equal(headers['webhook-id'], event.eventId);
  assert.throws(() => validateEvent(event), /invalid_event/);

  // A 410 blocks this subscription until renewal. The original delivery survives.
  assert.equal(engine.status().sources[0].paused, true);
  gone = false;
  now += 60_000;
  await engine.tick();
  assert.equal(posts.length, 2);
  const { result: renewed } = await call('events/subscribe', params);
  assert.equal(renewed.id, grant.id);
  assert.equal(Date.parse(renewed.refreshBefore), now + params.ttlMs);
  assert.equal(posts[2].event.type, 'verification');
  await engine.tick();
  assert.equal(posts.length, 4);
  assert.equal(posts[3].body, posts[1].body);
  assert.equal(engine.status().sources[0].pending, 0);
  assert.equal((await call('events/unsubscribe', { ...scope, delivery: { url } })).error.code, -32602);
  assert.equal((await call('events/unsubscribe', { ...scope, delivery })).result.resultType, 'complete');
  assert.equal(engine.status().sources[0].subscriptions, 0);
});
