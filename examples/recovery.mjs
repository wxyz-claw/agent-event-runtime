// A local transport for two fabricated page snapshots. No sockets or external actions.
import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { Inbox, SubscriptionRuntime, SubscriptionStore, syntheticSource } from 'agent-event-runtime';

const consumer = 'local-reader';
const interrupted = 75;

// The destination owns the idempotency key. Here the insert IS the effect.
function record(db, event) {
  return db.prepare('INSERT INTO changes(id) VALUES (?) ON CONFLICT(id) DO NOTHING')
    .run(event.event_id).changes;
}

async function firstAttempt() {
  const [{ body, now }] = await once(process, 'message');
  const inbox = new Inbox('inbox.sqlite');
  const db = new DatabaseSync('effects.sqlite');
  db.exec('CREATE TABLE changes(id TEXT PRIMARY KEY) STRICT');
  assert.equal(inbox.accept(consumer, Buffer.from(body), now), 'accepted');
  await inbox.workOnce(event => {
    assert.equal(record(db, event), 1);
    // Exit after the durable write, before job completion or a reply to the sender.
    process.exit(interrupted);
  }, { now, consumerId: consumer });
  throw Error('Expected an interrupted handler');
}

async function demonstrate(dir) {
  let now = 100_000;
  const file = join(dir, 'sender.sqlite');
  const sender = new SubscriptionStore(file);
  let first, id, baseline;
  try {
    const runtime = new SubscriptionRuntime({
      store: sender, now: () => now,
      sources: new Map([['page', syntheticSource([{ value: 'draft' }, { value: 'published' }])]]),
      routes: new Map([[consumer, {}]]),
    });
    const sub = await runtime.create('changes', {
      source_id: 'page', consumer_id: consumer, request_id: 'watch-page',
    });
    id = sub.subscription_id;
    baseline = sub.sequence;
    assert.equal(baseline, 0);
    now += 1000;
    await runtime.tick();
    first = sender.claimDelivery(now);
    assert.equal(first.attempt, 1);
    const child = fork(new URL(import.meta.url), ['--first-attempt'], {
      cwd: dir, env: {}, execArgv: [], timeout: 10000,
    });
    const exit = once(child, 'exit');
    child.send({ body: first.body, now });
    const [code] = await exit;
    assert.equal(code, interrupted);
    assert.ok(sender.finishDelivery(first, { accepted: false, code: 'transport_error', now }));
  } finally {
    sender.close();
  }

  // Reopen all stores. Advance a logical clock instead of sleeping through backoff.
  const reopened = new SubscriptionStore(file);
  const inbox = new Inbox(join(dir, 'inbox.sqlite'));
  const db = new DatabaseSync(join(dir, 'effects.sqlite'));
  try {
    const history = reopened.history(id);
    assert.equal(history.events.length, 1);
    assert.equal(history.events[0].event_id, first.event_id);
    assert.equal(history.events[0].kind, 'changed');
    const retryAt = reopened.get(id).delivery_head.next_ms;
    assert.ok(retryAt > now);
    assert.equal(reopened.claimDelivery(retryAt - 1), null);
    now = retryAt;
    const retry = reopened.claimDelivery(now);
    assert.equal(retry.body, first.body);
    const receipt = inbox.accept(consumer, Buffer.from(retry.body), now);
    assert.equal(receipt, 'duplicate');
    assert.ok(reopened.finishDelivery(retry, { accepted: true, code: 'accepted', now }));

    // Transport ACK and handler completion are independent.
    const running = inbox.status(consumer, first.event_id);
    assert.equal(running.state, 'running');
    now = running.lease_until;
    const apply = event => {
      if (record(db, event) !== 0) throw Error('Replayed an effect');
    };
    assert.equal(await inbox.workOnce(apply, { now }), null);
    now = inbox.status(consumer, first.event_id).available_at;
    const done = await inbox.workOnce(apply, { now });
    assert.equal(done.state, 'done');
    const effects = db.prepare('SELECT count(*) AS n FROM changes').get().n;
    assert.equal(effects, 1);
    const { delivery } = reopened.get(id);
    assert.equal(delivery.accepted, 1);
    return { baseline, events: history.events.length, consumerExit: interrupted,
      deliveryAttempts: retry.attempt, receipt, acknowledged: delivery.accepted,
      handlerAttempts: done.attempts, effects, pending: delivery.pending };
  } finally {
    db.close();
    inbox.close();
    reopened.close();
  }
}

if (process.send && process.argv[2] === '--first-attempt') {
  await firstAttempt();
} else {
  const dir = mkdtempSync(join(tmpdir(), 'event-recovery-'));
  try {
    console.log(JSON.stringify(await demonstrate(dir)));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
