import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { Readable, Writable } from 'node:stream';
import test from 'node:test';
import { serveStdio } from '../src/mcp.mjs';
import { SubscriptionRuntime } from '../src/runtime.mjs';
import { SubscriptionStore } from '../src/store.mjs';

const initParams = {
  protocolVersion: '2025-11-25', capabilities: {}, clientInfo: { name: 'fixture', version: '1' },
};
function request(id, method, params) {
  return { jsonrpc: '2.0', id, method, params };
}
function call(id, name, args) {
  return request(id, 'tools/call', { name, arguments: args });
}
function initialize(params = initParams) {
  return [
    request(1, 'initialize', params),
    { jsonrpc: '2.0', method: 'notifications/initialized' },
  ];
}
function encode(messages) {
  return messages.map(message => JSON.stringify(message) + '\n').join('');
}
async function exchange(parts, runtime = {}) {
  let transcript = '';
  const output = new Writable({
    write(chunk, _encoding, done) { transcript += chunk.toString(); done(); },
  });
  await serveStdio(runtime, { input: Readable.from(parts), output });
  return transcript.trimEnd().split('\n').filter(Boolean).map(line => JSON.parse(line));
}

test('negotiates each supported protocol and offers the current supported version for another proposal', async () => {
  for (const [proposed, expected] of [
    ['2025-11-25', '2025-11-25'], ['2025-06-18', '2025-06-18'], ['fixture-version', '2025-11-25'],
  ]) {
    const [init] = await exchange([encode(initialize({ ...initParams, protocolVersion: proposed }))]);
    assert.equal(init.id, 1);
    assert.equal(init.result.protocolVersion, expected);
    assert.deepEqual(init.result.capabilities, { tools: {} });
    assert.equal(init.result.serverInfo.name, 'agent-event-runtime');
  }
});

test('tools become available after negotiated initialization and a client notification', async () => {
  const messages = [
    request(0, 'tools/list'),
    request(1, 'initialize', { protocolVersion: '2025-11-25' }),
    ...initialize().slice(0, 1),
    request(2, 'tools/list'),
    ...initialize().slice(1),
    request(3, 'tools/list', { _meta: {} }),
    request(4, 'initialize', initParams),
    request(5, 'ping'),
    { jsonrpc: '2.0', method: 'notifications/fixture' },
    { jsonrpc: '2.0', id: 6, result: {} },
  ];
  const results = await exchange([encode(messages)]);
  assert.deepEqual(results.map(x => x.id), [0, 1, 1, 2, 3, 4, 5]);
  assert.deepEqual(results.slice(0, 4).map(x => x.error?.code), [-32002, -32602, undefined, -32002]);
  const list = results[4].result.tools;
  assert.deepEqual(list.map(x => x.name), [
    'subscribe_ready', 'subscribe_changes', 'subscribe_events', 'get_subscription', 'cancel_subscription', 'read_events',
    'create_subscription', 'preview_subscription', 'list_subscriptions', 'pause_subscription', 'resume_subscription', 'update_subscription', 'check_now',
    'redrive_delivery',
  ]);
  assert.ok(list.every(tool => tool.inputSchema.additionalProperties === false));
  assert.deepEqual(list[0].inputSchema.required, ['source_id', 'consumer_id', 'request_id', 'predicate']);
  assert.deepEqual(list[0].inputSchema.properties.predicate.oneOf, [{ required: ['equals'] }, { required: ['contains'] }]);
  const schemas = new Map(list.map(x => [x.name, x.inputSchema]));
  const config = schemas.get('create_subscription').properties.config;
  assert.equal(config.properties.version.const, 1);
  assert.deepEqual(config.then.required, ['predicate']);
  assert.deepEqual(config.else.not.required, ['predicate']);
  assert.equal(config.additionalProperties, false);
  assert.equal(config.properties.delivery.additionalProperties, false);
  assert.deepEqual(config.properties.deadline_ms.type, ['integer', 'null']);
  assert.deepEqual(config, schemas.get('preview_subscription').properties.config);
  const patch = schemas.get('update_subscription').properties.patch;
  assert.equal(patch.properties.version.const, 1);
  assert.equal(patch.minProperties, 2);
  assert.equal(patch.additionalProperties, false);
  assert.equal(schemas.get('list_subscriptions').properties.limit.default, 20);
  assert.equal(results[5].error.code, -32600);
  assert.deepEqual(results[6].result, {});
});

test('valid calls dispatch to the matching runtime operation and return both MCP representations', async () => {
  const trace = [];
  const runtime = {
    async create(mode, args) { trace.push([mode, args]); return { subscription_id: 'subscription-1', state: 'active' }; },
    async get(id) { trace.push(['get', id]); return { subscription_id: id, state: 'active' }; },
    cancel(id) { trace.push(['cancel', id]); return { subscription_id: id, state: 'canceled' }; },
  };
  const args = { source_id: 'source-1', consumer_id: 'consumer-1', request_id: 'request-1', interval_ms: 20, deadline_ms: 0 };
  const until = { ...args, predicate: { path: '/value', equals: null } };
  const results = await exchange([encode([
    ...initialize(), call(2, 'subscribe_ready', until), call(3, 'subscribe_changes', args),
    call(4, 'subscribe_events', args), call(5, 'get_subscription', { subscription_id: 'subscription-1' }),
    call(6, 'cancel_subscription', { subscription_id: 'subscription-1' }),
  ])], runtime);
  assert.deepEqual(trace, [['until', until], ['changes', args], ['emitted', args], ['get', 'subscription-1'], ['cancel', 'subscription-1']]);
  for (const reply of results.slice(1)) {
    assert.equal(reply.result.isError, false);
    assert.deepEqual(reply.result.structuredContent, JSON.parse(reply.result.content[0].text));
  }
});

test('malformed calls have protocol errors and invalid tool arguments never reach a source', async () => {
  const args = { source_id: 'source-1', consumer_id: 'consumer-1', request_id: 'request-1' };
  const cases = [
    ['subscribe_changes', { ...args, consumer_id: '/generated/input' }],
    ['subscribe_changes', { ...args, interval_ms: 19 }],
    ['subscribe_changes', { ...args, interval_ms: 86400001 }],
    ['subscribe_changes', { ...args, deadline_ms: 1.5 }],
    ['subscribe_changes', { ...args, deadline_ms: -1 }],
    ['subscribe_changes', { ...args, request_id: 'a'.repeat(129) }],
    ['subscribe_changes', { ...args, predicate: { path: '', equals: true } }],
    ['subscribe_ready', args],
    ['subscribe_ready', { ...args, predicate: { path: 'value', equals: true } }],
    ['subscribe_ready', { ...args, predicate: { path: '', contains: '', equals: true } }],
    ['get_subscription', { subscription_id: 'subscription-1', route: 'generated' }],
    ['cancel_subscription', {}],
  ];
  const results = await exchange([encode([
    ...initialize(), call(2, 'generated-input-label', {}),
    request(3, 'tools/call', { name: 'get_subscription', arguments: [] }), request(4, 'generated-method'),
    ...cases.map(([name, input], i) => call(i + 5, name, input)),
  ])]);
  assert.deepEqual(results.slice(1, 4).map(r => r.error.code), [-32602, -32602, -32601]);
  assert.ok(!JSON.stringify(results).includes('generated-input-label'));
  const invalid = results.slice(4);
  assert.equal(invalid.length, cases.length);
  assert.ok(invalid.every(r => r.result.isError && r.result.structuredContent.error === 'invalid_request'));
});

const controls = ['createConfigured', 'preview', 'list', 'pause', 'resume', 'update', 'checkNow'];
const minimalConfig = { version: 1, mode: 'changes', source_id: 'source-1', consumer_id: 'consumer-1' };

test('controls pass the requested configuration, edit, revision and operation sequence to the runtime', async () => {
  const trace = [];
  const runtime = Object.fromEntries(controls.map(name => [name, (...args) => {
    trace.push([name, ...args]);
    return { operation: name };
  }]));
  const full = {
    ...minimalConfig, mode: 'until', predicate: { path: '/phase', equals: 'ready' },
    interval_ms: 20, deadline_ms: null, delivery: { enabled: false },
  };
  const paused = { subscription_id: 'subscription-1', expected_revision: 1 };
  const filtered = { state: 'paused', after: 'subscription-1', limit: 50 };
  const patch = { version: 1, deadline_ms: null, delivery: { enabled: true }, interval_ms: 86400000 };
  const high = Number.MAX_SAFE_INTEGER;
  const requests = [
    ['create_subscription', { config: minimalConfig, request_id: 'req-1' }],
    ['preview_subscription', { config: minimalConfig }],
    ['preview_subscription', { config: full, subscription_id: 'subscription-1' }],
    ['list_subscriptions', {}], ['list_subscriptions', filtered], ['pause_subscription', paused],
    ['resume_subscription', { ...paused, expected_revision: high }],
    ['update_subscription', { ...paused, patch }],
    ['check_now', { ...paused, operation_seq: high }], ['check_now', { ...paused, operation_seq: high }],
  ];
  const replies = await exchange([encode([...initialize(), ...requests.map(([name, args], i) => call(i + 2, name, args))])], runtime);
  assert.deepEqual(trace, [
    ['createConfigured', minimalConfig, 'req-1'], ['preview', minimalConfig, undefined], ['preview', full, 'subscription-1'],
    ['list', {}], ['list', filtered], ['pause', 'subscription-1', 1], ['resume', 'subscription-1', high],
    ['update', 'subscription-1', 1, patch], ['checkNow', 'subscription-1', 1, high], ['checkNow', 'subscription-1', 1, high],
  ]);
  for (const [index, reply] of replies.slice(1).entries()) {
    assert.equal(reply.result.isError, false);
    assert.deepEqual(reply.result.structuredContent, { operation: trace[index][0] });
    assert.deepEqual(reply.result.structuredContent, JSON.parse(reply.result.content[0].text));
  }
});

test('control argument validation rejects unregistered endpoint fields and malformed nested configurations before dispatch', async () => {
  const fixtureUrl = 'http://127.0.0.1:1/inbox';
  const marker = 'generated-unaccepted-field';
  const predicate = { path: '/state', equals: 'ready' };
  const invalidConfigs = [
    null, [], { ...minimalConfig, version: 2 }, { ...minimalConfig, mode: 'other' },
    { ...minimalConfig, mode: 'until' }, { ...minimalConfig, mode: 'until', predicate: { path: 'state', equals: true } },
    { ...minimalConfig, predicate }, { ...minimalConfig, mode: 'emitted', predicate },
    { ...minimalConfig, interval_ms: 19 }, { ...minimalConfig, deadline_ms: -1 },
    { ...minimalConfig, source_id: fixtureUrl }, { ...minimalConfig, url: fixtureUrl }, { ...minimalConfig, key: marker },
    { ...minimalConfig, delivery: { enabled: true, url: fixtureUrl } },
    { ...minimalConfig, delivery: { enabled: false, key: marker } }, { ...minimalConfig, delivery: { enabled: 1 } },
  ];
  const target = { subscription_id: 'subscription-1', expected_revision: 1 };
  const invalidPatches = [
    null, { version: 1 }, { version: 2, interval_ms: 20 }, { version: 1, interval_ms: 86400001 },
    { version: 1, deadline_ms: false }, { version: 1, source_id: 'other' }, { version: 1, mode: 'until' },
    { version: 1, consumer_id: 'other' }, { version: 1, predicate: { path: '/', equals: 1, contains: '1' } },
    { version: 1, delivery: { enabled: true, url: fixtureUrl } }, { version: 1, key: marker },
  ];
  const cases = [
    ...invalidConfigs.flatMap(config => [
      ['create_subscription', { config, request_id: 'request-1' }], ['preview_subscription', { config }],
    ]),
    ...invalidPatches.map(patch => ['update_subscription', { ...target, patch }]),
    ['create_subscription', { config: minimalConfig }], ['preview_subscription', { config: minimalConfig, subscription_id: '' }],
    ['list_subscriptions', { state: 'pending' }], ['list_subscriptions', { after: fixtureUrl }], ['list_subscriptions', { limit: 0 }],
    ['list_subscriptions', { limit: 51 }], ['list_subscriptions', { state: 'active', endpoint: fixtureUrl }],
    ['pause_subscription', { subscription_id: 'subscription-1' }], ['pause_subscription', { ...target, expected_revision: 0 }],
    ['resume_subscription', { ...target, expected_revision: 1.25 }], ['resume_subscription', { ...target, expected_revision: Number.MAX_SAFE_INTEGER + 1 }],
    ['check_now', target], ['check_now', { ...target, operation_seq: 0 }], ['check_now', { ...target, operation_seq: '1' }],
    ['check_now', { ...target, operation_seq: Number.MAX_SAFE_INTEGER + 1 }],
  ];
  let calls = 0;
  const runtime = Object.fromEntries(controls.map(name => [name, () => { calls++; return {}; }]));
  const replies = await exchange([encode([...initialize(), ...cases.map(([name, args], i) => call(i + 2, name, args))])], runtime);
  assert.equal(calls, 0);
  assert.equal(replies.length, cases.length + 1);
  for (const reply of replies.slice(1)) {
    assert.equal(reply.result.isError, true);
    assert.deepEqual(reply.result.structuredContent, { error: 'invalid_request' });
  }
  const text = JSON.stringify(replies);
  assert.ok(!text.includes(marker));
  assert.ok(!text.includes(fixtureUrl));
});

test('control failures preserve the documented error categories and redact arbitrary diagnostic detail', async () => {
  const codes = ['revision_conflict', 'subscription_terminal', 'subscription_paused', 'operation_conflict', 'check_pending', 'unsupported_control'];
  const runtime = { async checkNow(_id, _revision, sequence) {
    throw Object.assign(new Error('synthetic-runtime-detail'), { code: codes[sequence - 1] ?? 'generated-unknown-code' });
  } };
  const requests = Array.from({ length: codes.length + 1 }, (_, i) => call(i + 2, 'check_now', {
    subscription_id: 'subscription-1', expected_revision: 1, operation_seq: i + 1,
  }));
  const replies = await exchange([encode([...initialize(), ...requests])], runtime);
  assert.deepEqual(replies.slice(1).map(r => r.result.structuredContent.error), [...codes, 'store_error']);
  assert.ok(replies.slice(1).every(r => r.result.isError));
  assert.ok(!JSON.stringify(replies).includes('synthetic-runtime-detail'));
  assert.ok(!JSON.stringify(replies).includes('generated-unknown-code'));
});

test('subscribe_ready describes an unchecked result when the source is busy', async t => {
  const store = new SubscriptionStore(':memory:');
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  let reads = 0;
  const source = async () => {
    if (++reads === 1) {
      entered.resolve();
      await release.promise;
    }
    return {version: 1, contract: 'durable_ready', coverage: 'complete', authority: 'authoritative',
      value: {ready: true}};
  };
  const runtime = new SubscriptionRuntime({
    store, sources: new Map([['job', source]]), routes: new Map([['inbox', {}]]), now: () => 1000,
  });
  const args = {source_id: 'job', consumer_id: 'inbox', request_id: 'first', predicate: {path: '/ready', equals: true}};
  const first = runtime.create('until', args);
  t.after(async () => {
    release.resolve();
    await first;
    await runtime.stop();
    store.close();
  });
  await entered.promise;
  const [, catalog, second] = await exchange([encode([...initialize(),
    request(2, 'tools/list', {}),
    call(3, 'subscribe_ready', {...args, request_id: 'second'}),
  ])], runtime);
  const result = second.result.structuredContent;
  assert.deepEqual([result.state, result.truth, result.sequence, reads], ['active', 'UNKNOWN', 0, 1]);
  release.resolve();
  await first;
  await runtime.tick();
  const checked = runtime.get(result.subscription_id);
  assert.deepEqual([checked.state, checked.truth, checked.sequence, reads], ['ready', 'TRUE', 1, 2]);

  const {description} = catalog.result.tools.find(tool => tool.name === 'subscribe_ready');
  assert.match(description, /busy/i);
  assert.match(description, /\bactive\b/);
  assert.match(description, /\bUNKNOWN\b/);
  assert.match(description, /before (the )?(first|initial) check/i);
});

test('a full subscription store reports capacity over MCP and still accepts a creation retry', async t => {
  const store = new SubscriptionStore(':memory:', {maxSubscriptions: 1});
  t.after(() => store.close());
  const runtime = new SubscriptionRuntime({
    store, sources: new Map([['events', null]]), routes: new Map([['inbox', {}]]),
  });
  const args = {source_id: 'events', consumer_id: 'inbox', request_id: 'first'};
  const [, first, full, retry] = await exchange([encode([...initialize(),
    call(2, 'subscribe_events', args),
    call(3, 'subscribe_events', {...args, request_id: 'second'}),
    call(4, 'subscribe_events', args),
  ])], runtime);
  assert.equal(first.result.structuredContent.state, 'active');
  assert.equal(full.result.isError, true);
  assert.deepEqual(full.result.structuredContent, {error: 'capacity'});
  assert.equal(retry.result.structuredContent.subscription_id, first.result.structuredContent.subscription_id);
});

test('runtime failures yield only fixed diagnostic codes', async () => {
  const runtime = {
    get(id) {
      if (id === 'absent') return null;
      if (id === 'known') throw Object.assign(new Error('synthetic-private-detail'), { code: 'capacity' });
      throw new Error('synthetic-private-detail');
    },
  };
  const results = await exchange([encode([...initialize(),
    ...['absent', 'known', 'other'].map((id, i) => call(i + 2, 'get_subscription', { subscription_id: id })),
  ])], runtime);
  assert.deepEqual(results.slice(1).map(r => r.result.structuredContent.error), ['subscription_not_found', 'capacity', 'store_error']);
  assert.ok(!JSON.stringify(results).includes('synthetic-private-detail'));
});

test('history applies defaults, validates cursors and supports repeated read-only pages', async () => {
  const trace = [];
  const events = [{ sequence: 1 }, { sequence: 2 }, { sequence: 3 }];
  const runtime = {
    history(id, { after_sequence, limit }) {
      trace.push([id, after_sequence, limit]);
      const remaining = events.filter(e => e.sequence > after_sequence);
      const page = remaining.slice(0, limit);
      return { events: page, has_more: page.length < remaining.length, next_sequence: page.at(-1)?.sequence ?? after_sequence };
    },
  };
  const read = (id, extra = {}) => call(id, 'read_events', { subscription_id: 'subscription-1', ...extra });
  const replies = await exchange([encode([
    ...initialize(), read(2), read(3, { limit: 1 }), read(4, { after_sequence: 1, limit: 1 }),
    read(5, { after_sequence: 1, limit: 1 }), read(6, { after_sequence: 3 }),
    read(7, { after_sequence: -1 }), read(8, { after_sequence: 1.5 }), read(9, { limit: 0 }),
    read(10, { limit: 51 }), read(11, { acknowledge: true }),
  ])], runtime);
  assert.deepEqual(trace, [
    ['subscription-1', 0, 20], ['subscription-1', 0, 1], ['subscription-1', 1, 1], ['subscription-1', 1, 1], ['subscription-1', 3, 20],
  ]);
  const pages = replies.slice(1, 6).map(r => r.result.structuredContent);
  assert.deepEqual(pages[0], { events, next_sequence: 3, has_more: false });
  assert.deepEqual(pages[1], { events: [events[0]], next_sequence: 1, has_more: true });
  assert.deepEqual(pages[2], { events: [events[1]], next_sequence: 2, has_more: true });
  assert.deepEqual(pages[3], pages[2]);
  assert.deepEqual(pages[4], { events: [], next_sequence: 3, has_more: false });
  assert.ok(replies.slice(6).every(r => r.result.isError && r.result.structuredContent.error === 'invalid_request'));
});

test('preserves split UTF-8 and rejects oversized, malformed and unterminated frames without losing the next request', async () => {
  const split = Buffer.from(encode([request('glyph-☀', 'ping')]));
  const middle = split.indexOf(Buffer.from('☀')) + 1;
  const replies = await exchange([
    split.subarray(0, middle), split.subarray(middle),
    Buffer.alloc(64000, 32), Buffer.alloc(1537, 32), Buffer.from('\n'),
    Buffer.from([0xff, 10]), Buffer.from('{}\n'),
    encode([request(9, 'ping')]), JSON.stringify(request(10, 'ping')),
  ]);
  assert.deepEqual(replies.map(r => r.id), ['glyph-☀', null, null, null, 9, null]);
  assert.deepEqual(replies.map(r => r.error?.code), [undefined, -32700, -32700, -32600, undefined, -32700]);
});

test('a blocked response stream applies backpressure to later tool calls', async () => {
  let release;
  let firstWrite;
  const blocked = new Promise(resolve => { firstWrite = resolve; });
  const output = new Writable({
    highWaterMark: 1,
    write(_data, _encoding, done) {
      if (release) return done();
      release = done;
      firstWrite();
    },
  });
  let calls = 0;
  const requests = Array.from({ length: 20 }, (_, i) => call(i + 2, 'get_subscription', { subscription_id: 'subscription-1' }));
  const runtime = { get() { calls++; return { state: 'active' }; } };
  const serving = serveStdio(runtime, { input: Readable.from([encode([...initialize(), ...requests])]), output });
  await blocked;
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(calls, 0);
  release();
  await serving;
  assert.equal(calls, 20);
});

test('stdio answers a subprocess client before EOF and closes on input EOF', { timeout: 5000 }, async t => {
  const moduleUrl = new URL('../src/mcp.mjs', import.meta.url).href;
  const entry = `
    import { serveStdio } from ${JSON.stringify(moduleUrl)};
    await serveStdio({ create(mode) { return { state: mode === 'until' ? 'ready' : 'active' }; } });
  `;
  const child = spawn(process.execPath, ['--input-type=module', '-e', entry], { env: {}, stdio: ['pipe', 'pipe', 'pipe'] });
  const exited = once(child, 'close');
  t.after(() => child.kill());
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  child.stdin.write(encode([initialize()[0]]));
  const init = JSON.parse((await lines.next()).value);
  assert.equal(init.result.protocolVersion, initParams.protocolVersion);
  child.stdin.write(encode([initialize()[1], call('client-2', 'subscribe_ready', {
    source_id: 'source-1', consumer_id: 'consumer-1', request_id: 'request-1',
    predicate: { path: '/state', contains: 'ready' },
  })]));
  const reply = JSON.parse((await lines.next()).value);
  assert.equal(reply.id, 'client-2');
  assert.deepEqual(reply.result.structuredContent, { state: 'ready' });
  child.stdin.end();
  assert.deepEqual(await exited, [0, null]);
  assert.equal((await lines.next()).done, true);
});
