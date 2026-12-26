import test from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  observationSource,
  previewObservation,
} from '../observation-source.mjs';
import { EventEngine } from '../engine.mjs';
import { EventStore } from '../store.mjs';
import { EventError } from '../webhook.mjs';

const scope = 'fixture';
const ready = value => ({ version: 1, contract: 'durable_ready', coverage: 'complete', authority: 'authoritative', value });
const changed = value => ({ version: 1, contract: 'observe_change', coverage: 'complete', authority: 'authoritative', value });
const emitted = (source_event_id, value, cursor) => ({
  version: 1, contract: 'source_emitted', coverage: 'complete', authority: 'authoritative',
  source_event_id, value, ...(cursor ? { cursor } : {}),
});

function makeSource(contract, read, options = {}) {
  return observationSource({
    id: 'fixture-source', scopeKey: 'scope_id', scopes: [scope], pollMs: 60_000,
    authorize: async () => {}, read, contract, ...options,
  });
}

test('durable_ready emits one stable record on the first TRUE observation', async () => {
  let value = { phase: 'waiting' };
  const source = makeSource('durable_ready', async () => ready(value), { predicate: { path: '/phase', equals: 'ready' } });
  const sub = { id: 'sub-a', checkpoint: {}, records: {} };
  const first = await source.snapshot(scope, { subscriptions: [sub] });
  assert.deepEqual(first.bySubscription['sub-a'], []);
  assert.equal(first.checkpoints['sub-a'].observation_source.matched, undefined);
  value = { phase: 'ready' };
  const second = await source.snapshot(scope, { subscriptions: [{ ...sub, checkpoint: first.checkpoints['sub-a'] }] });
  assert.deepEqual(second.bySubscription['sub-a'], [{ id: 'ready', version: second.bySubscription['sub-a'][0].version }]);
  const third = await source.snapshot(scope, { subscriptions: [{ ...sub, checkpoint: second.checkpoints['sub-a'] }] });
  assert.deepEqual(third.bySubscription['sub-a'], []);
  assert.equal(second.checkpoints['sub-a'].observation_source.matched, true);
  assert.equal(source.firstObservation, 'emit');
});

test('observe_change keeps independent quiet baselines and emits each distinct version', async () => {
  let value = { count: 0 };
  const source = makeSource('observe_change', async () => changed(value));
  const a = { id: 'sub-a', checkpoint: {}, records: {} };
  const b = { id: 'sub-b', checkpoint: {}, records: {} };
  const initial = await source.snapshot(scope, { subscriptions: [a, b] });
  assert.equal(initial.bySubscription['sub-a'][0].id, 'value');
  assert.deepEqual(initial.bySubscription['sub-b'],initial.bySubscription['sub-a']);
  value = { count: 1 };
  const next = await source.snapshot(scope, { subscriptions: [
    { ...a, checkpoint: initial.checkpoints['sub-a'] },
    { ...b, checkpoint: initial.checkpoints['sub-b'] },
  ] });
  assert.equal(next.bySubscription['sub-a'][0].id, 'value');
  assert.deepEqual(next.bySubscription['sub-a'], next.bySubscription['sub-b']);
  value = { count: 0 };
  const again = await source.snapshot(scope, { subscriptions: [
    { ...a, checkpoint: next.checkpoints['sub-a'] },
  ] });
  assert.equal(again.bySubscription['sub-a'][0].id, 'value');
  assert.notEqual(next.checkpoints['sub-a'].observation_source.value_digest,
    again.checkpoints['sub-a'].observation_source.value_digest);
});

test('source_emitted hashes stable IDs, suppresses identical replay, and rejects payload conflicts', async () => {
  let observation = emitted('private-looking-source-id', { item: 1 }, 'cursor-1');
  const source = makeSource('source_emitted', async () => observation);
  const sub = { id: 'sub-a', checkpoint: {}, records: {} };
  const first = await source.snapshot(scope, { subscriptions: [sub] });
  const row = first.bySubscription['sub-a'][0];
  assert.match(row.id, /^[0-9a-f]{64}$/u);
  assert.notEqual(row.id, 'private-looking-source-id');
  assert.equal(first.checkpoints['sub-a'].observation_source.cursor, 'cursor-1');
  const second = await source.snapshot(scope, { subscriptions: [{ ...sub, checkpoint: first.checkpoints['sub-a'], records: { [row.id]: row.version } }] });
  assert.deepEqual(second.bySubscription['sub-a'], []);
  observation = emitted('private-looking-source-id', { item: 2 }, 'cursor-2');
  await assert.rejects(
    source.snapshot(scope, { subscriptions: [{ ...sub, checkpoint: first.checkpoints['sub-a'], records: { [row.id]: row.version } }] }),
    error => error instanceof EventError && error.code === -32015 && error.message === 'source_scan_uncertain',
  );
});

test('EventEngine accepts the bridge checkpoint and emits opted-in first observations', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'observation-source-engine-'));
  let store;
  t.after(() => { store?.close(); rmSync(directory, { recursive: true, force: true }); });
  let value = { phase: 'ready' };
  const source = makeSource('durable_ready', async () => ready(value), { predicate: { path: '/phase', equals: 'ready' } });
  const sent = [];
  store = new EventStore(directory);
  const engine = new EventEngine({
    store, owner: 'fixture-owner', sources: [source], sessionMs: null, maxTtlMs: 3_600_000,
    post: async (_url, _headers, body) => {
      const message = JSON.parse(body);
      if (message.type === 'verification') return { ok: true, body };
      sent.push(message);
      return { ok: true, status: 204 };
    },
  });
  const secret = `whsec_${randomBytes(32).toString('base64')}`;
  await engine.subscribe({
    name: 'fixture-source.ready.created',
    arguments: { scope_id: scope },
    delivery: { mode: 'webhook', url: 'https://receiver.example.test', secret },
  });
  await engine.tick();
  assert.equal(sent.length, 1);
  assert.equal(sent[0].data.record_id, 'ready');
  assert.equal(store.state.subscriptions[0].checkpoint.contract, source.contract);
  source.validateCheckpoint(store.state.subscriptions[0].checkpoint, store.state.subscriptions[0].records);
  await engine.tick();
  assert.equal(sent.length, 1);
  engine.pause();
});

test('partial, advisory, malformed, and UNKNOWN observations do not advance', async () => {
  for (const observation of [
    { ...ready({ phase: 'ready' }), coverage: 'partial' },
    { ...ready({ phase: 'ready' }), authority: 'advisory' },
    { version: 1, contract: 'durable_ready', coverage: 'complete', authority: 'authoritative' },
  ]) {
    const source = makeSource('durable_ready', async () => observation, { predicate: { path: '/phase', equals: 'ready' } });
    await assert.rejects(source.snapshot(scope, { subscriptions: [{ id: 'sub-a', checkpoint: {}, records: {} }] }),
      error => error instanceof EventError && error.code === -32015 &&
        error.message === (observation.value ? 'observation_incomplete' : 'source_scan_uncertain'));
  }
});

test('preview returns only observation status and predicate truth', () => {
  assert.deepEqual(previewObservation(ready({ phase: 'ready', private: 'never-return' }), {
    contract: 'durable_ready', predicate: { path: '/phase', equals: 'ready' },
  }), { coverage: 'complete', authority: 'authoritative', truth: 'TRUE', code: null });
  assert.deepEqual(previewObservation({ version: 1 }, { contract: 'durable_ready', predicate: { path: '/phase', equals: 'ready' } }), {
    coverage: 'failed', authority: 'advisory', truth: 'UNKNOWN', code: 'source_invalid',
  });
});

test('source binding changes when contract or predicate semantics change', () => {
  const a = makeSource('durable_ready', async () => ready({ phase: 'ready' }), { predicate: { path: '/phase', equals: 'ready' } });
  const b = makeSource('durable_ready', async () => ready({ phase: 'ready' }), { predicate: { path: '/phase', equals: 'done' } });
  assert.notEqual(a.contract, b.contract);
});
