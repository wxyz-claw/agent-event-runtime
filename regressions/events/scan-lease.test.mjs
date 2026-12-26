import test from 'node:test';
import assert from 'node:assert/strict';
import {setup, deferred} from './helpers.mjs';

async function stalled(t, {ttlMs = 7200000, sessionMs = 7200000} = {}) {
  const h = setup(t, {sessionMs});
  const entered = deferred();
  const release = deferred();
  let captures = 0;
  let signal;
  h.source.snapshot = async (_scope, options) => {
    signal = options.signal;
    captures++;
    entered.resolve();
    await release.promise;
    if (signal.aborted) throw signal.reason;
    captures++;
    return {complete: true, bySubscription: {}, checkpoints: {}};
  };
  await h.engine.subscribe({...h.params(), ttlMs});
  const work = h.engine.tick();
  let timer;
  try {
    await Promise.race([entered.promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('fixture scan did not start')), 10000);
    })]);
  } finally { clearTimeout(timer); }
  t.after(() => { release.resolve(); h.engine.pause(); });
  return {h, work, release, get captures() { return captures; }, get signal() { return signal; }};
}

test('unsubscribe cancels a planned generation before another source capture', async t => {
  const r = await stalled(t);
  await r.h.engine.unsubscribe(r.h.params());
  assert.equal(r.signal.aborted, true);
  r.release.resolve();
  await r.work;
  assert.equal(r.captures, 1);
  assert.equal(r.h.store.state.subscriptions.length, 0);
});

test('finite lease expiry aborts an in-flight snapshot without another scheduler tick', {timeout: 5000}, async t => {
  t.mock.timers.enable({apis: ['setTimeout']});
  const r = await stalled(t, {ttlMs: 2000, sessionMs: null});
  r.h.advance(1999);
  t.mock.timers.tick(1999);
  assert.equal(r.signal.aborted, false);
  r.h.advance(1);
  t.mock.timers.tick(1);
  assert.equal(r.signal.aborted, true);
  await r.work;
  r.release.resolve();
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(r.captures, 1);
});

test('removing one subscription preserves a shared scan authorized by another', async t => {
  const h = setup(t);
  const entered = deferred();
  const release = deferred();
  let signal;
  h.source.snapshot = async (_scope, options) => {
    signal = options.signal;
    entered.resolve();
    await release.promise;
    return {complete: true,
      bySubscription: Object.fromEntries(options.subscriptions.map(s => [s.id, []])),
      checkpoints: Object.fromEntries(options.subscriptions.map(s => [s.id, {contract: h.source.contract}]))};
  };
  await h.engine.subscribe(h.params());
  await h.engine.subscribe(h.params('modified'));
  const work = h.engine.tick();
  await entered.promise;
  await h.engine.unsubscribe(h.params());
  assert.equal(signal.aborted, false);
  release.resolve();
  await work;
  assert.equal(h.store.state.subscriptions.length, 1);
  assert.equal(h.store.state.subscriptions[0].baselinePending, false);
});

test('scan quiescence drains existing callbacks and captures no new records', async t => {
  let accept = false;
  const delivered = [];
  const h = setup(t, {post: async (_url, _headers, body) => {
    const event = JSON.parse(body);
    if (event.type === 'verification') return {ok: true, status: 200, body};
    if (accept) delivered.push(event);
    return {ok: accept, status: accept ? 200 : 503};
  }});
  let scans = 0;
  const snapshot = h.source.snapshot;
  h.source.snapshot = (...args) => { scans++; return snapshot(...args); };
  await h.engine.subscribe(h.params());
  await h.engine.tick();
  h.rows([{id: 'fixture-queued', version: 'a'.repeat(64)}]);
  h.advance(60000);
  await h.engine.tick();
  assert.equal(h.store.state.subscriptions[0].pending.length, 1);
  h.engine.quiesceScans();
  const before = scans;
  accept = true;
  h.rows([{id: 'fixture-during-drain', version: 'b'.repeat(64)}]);
  h.advance(60000);
  await h.engine.tick();
  assert.equal(scans, before);
  assert.equal(delivered.length, 1);
  assert.equal(delivered[0].data.record_id, 'fixture-queued');
  assert.equal(h.store.state.subscriptions[0].pending.length, 0);
  assert.equal(h.engine.status().scans_quiesced, true);
});

test('uncertain durable state aborts an already-running snapshot', async t => {
  const r = await stalled(t);
  r.h.store.save = () => { throw new Error('synthetic storage failure'); };
  await assert.rejects(r.h.engine.unsubscribe(r.h.params()), {data: {reason: 'storage_uncertain_restart_required'}});
  assert.equal(r.signal.aborted, true);
  r.release.resolve();
  await assert.rejects(r.work, {data: {reason: 'storage_uncertain_restart_required'}});
  assert.equal(r.captures, 1);
});

test('quiescing mid-scan preserves the interruption warning while draining pending callbacks', async t => {
  let accept = false;
  const delivered = [];
  const h = setup(t, {post: async (_url, _headers, body) => {
    const event = JSON.parse(body);
    if (event.type === 'verification') return {ok: true, status: 200, body};
    if (accept) delivered.push(event);
    return {ok: accept, status: accept ? 200 : 503};
  }});
  await h.engine.subscribe(h.params());
  await h.engine.tick();
  h.rows([{id: 'fixture-queued', version: 'a'.repeat(64)}]);
  h.advance(60000);
  await h.engine.tick();
  const entered = deferred();
  let signal;
  h.source.snapshot = (_scope, options) => { signal = options.signal; entered.resolve(); return new Promise(() => {}); };
  h.advance(60000);
  const work = h.engine.tick();
  await entered.promise;
  accept = true;
  h.engine.quiesceScans();
  await work;
  const sub = h.store.state.subscriptions[0];
  assert.equal(signal.aborted, true);
  assert.equal(delivered.length, 1);
  assert.equal(sub.pending.length, 0);
  assert.equal(sub.failures, 0);
  assert.equal(sub.readRetryAt, undefined);
  assert.equal(sub.warning, 'interrupted_scan_review_required');
});

test('expired quiesced callbacks remain visible and block cancellation until renewed and drained', async t => {
  let accept = false;
  const delivered = [];
  const h = setup(t, {sessionMs: null, post: async (_url, _headers, body) => {
    const event = JSON.parse(body);
    if (event.type === 'verification') return {ok: true, status: 200, body};
    if (accept) delivered.push(event);
    return {ok: accept, status: accept ? 200 : 503};
  }});
  await h.engine.subscribe(h.params());
  await h.engine.tick();
  h.rows([{id: 'fixture-queued', version: 'a'.repeat(64)}]);
  h.advance(60000);
  await h.engine.tick();
  const before = structuredClone(h.store.state.subscriptions[0]);
  const eventId = before.pending[0].event.eventId;
  h.engine.quiesceScans();
  h.advance(7200000);
  await h.engine.tick();
  assert.equal(h.store.state.subscriptions.length, 1);
  assert.equal(h.engine.status().sources[0].pending, 1);
  assert.equal(h.engine.status().drain_blocked_by_expired_lease, true);
  assert.equal(delivered.length, 0);
  await assert.rejects(h.engine.unsubscribe(h.params()), {data: {reason: 'outbox_drain_required'}});
  assert.equal(h.store.state.subscriptions[0].pending[0].event.eventId, eventId);
  accept = true;
  await h.engine.subscribe(h.params());
  assert.equal(h.store.state.subscriptions[0].generation, before.generation);
  await h.engine.tick();
  assert.equal(delivered[0].event_id ?? delivered[0].eventId, eventId);
  assert.equal(h.engine.status().sources[0].pending, 0);
  assert.equal(h.engine.status().drain_blocked_by_expired_lease, false);
});
