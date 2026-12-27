import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { lstatSync } from 'node:fs';
import { isAbsolute } from 'node:path';
import { canonical, digest, validateEvent } from './sdk.mjs';
import { unknownOptions } from './options.mjs';
import { journalStore, markJournal } from './store.mjs';
import { createWebhookSource } from './webhook-source.mjs';

const options = new Set(['path','sourceId','consumerId','subscriptionId','capacity','binding','keyId','key',
  'witness','authorize','enroll','now','requestsPerMinute']);
const hash = s => typeof s === 'string' && /^[a-f0-9]{64}$/.test(s);
const id = s => typeof s === 'string' && /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(s);
const same = (a,b) => canonical(a) === canonical(b);
function requireProof(condition) {
  if (!condition) throw Error('webhook_journal_unavailable');
}

export function webhookJournalGenesis({sourceId,consumerId,subscriptionId,capacity,binding,keyId,key}) {
  requireProof([sourceId,consumerId,subscriptionId,keyId].every(id) && hash(binding) &&
    Number.isSafeInteger(capacity) && capacity >= 1 && capacity <= 9999 &&
    Buffer.isBuffer(key) && key.length >= 32 && key.length <= 256);
  const fingerprint = createHash('sha256').update(key).digest('hex');
  return {sequence:0,digest:digest(['fixed-webhook-v1',sourceId,consumerId,subscriptionId,1,
    capacity,binding,keyId,fingerprint])};
}

// An authorized host owns an independent, rollback-resistant store. Never
// synthesize a missing grant from the local database or an earlier decision.
function synchronous(value) {
  if (value && typeof value.then === 'function') {
    Promise.resolve(value).catch(()=>{});
    throw Error('webhook_journal_unavailable');
  }
  return value;
}

function headValid(head,capacity) {
  return head && Number.isSafeInteger(head.sequence) && head.sequence >= 0 &&
    head.sequence <= capacity && hash(head.digest) && Object.keys(head).length === 2;
}

function extend(head,row,subscriptionId) {
  const event = validateEvent(JSON.parse(row.body));
  requireProof(JSON.stringify(event) === row.body && row.source_event_digest === event.evidence.source_event_digest &&
    event.version === 2 && event.kind === 'emitted' && event.event_id === row.event_id &&
    event.subscription_id === subscriptionId && event.sequence === head.sequence+1 && row.sequence === event.sequence &&
    row.state === 'pending' && row.attempt === 0 && row.payload_digest === event.evidence.source_digest);
  return {sequence:event.sequence,digest:digest([head.digest,event.digest])};
}

const rows = `SELECT e.sequence,e.event_id,e.body,o.state,o.attempt,p.payload_digest,p.source_event_digest
  FROM events e JOIN outbox o USING(event_id) JOIN emitted p ON p.watch_id=e.watch_id
  AND p.source_event_digest=json_extract(e.body,'$.evidence.source_event_digest')
  WHERE e.watch_id=? AND e.sequence>? ORDER BY e.sequence`;

// Check every row once per exclusive open, including the correspondence
// between receipt keys, event bytes and the disabled delivery queue.
function replay(store,{sourceId,consumerId,subscriptionId,capacity},genesis,committed) {
  const row = store.controlRow(subscriptionId);
  const config = JSON.parse(row.config);
  requireProof(row.source_id === sourceId && row.consumer_id === consumerId && row.mode === 'emitted' &&
    row.revision === 1 && row.state === 'active' && row.pruned_through === 0 && row.deadline_ms === null &&
    row.next_read_ms === null && row.collect_token === null && config.delivery.enabled === false &&
    config.mode === row.mode && config.source_id === sourceId && config.consumer_id === consumerId &&
    row.sequence <= capacity && store.one('SELECT count(*) n FROM watches').n === 1 &&
    !store.one('SELECT 1 FROM manual_checks'));
  for (const table of ['events','emitted','outbox']) {
    requireProof(store.one('SELECT count(*) n FROM '+table).n === row.sequence);
  }
  let head = genesis;
  requireProof(committed.sequence <= row.sequence);
  if (committed.sequence === 0) requireProof(same(head,committed));
  const seen = new Set();
  for (const entry of store.db.prepare(rows).iterate(subscriptionId,0)) {
    requireProof(!seen.has(entry.source_event_digest));
    seen.add(entry.source_event_digest);
    head = extend(head,entry,subscriptionId);
    if (head.sequence === committed.sequence) requireProof(same(head,committed));
  }
  requireProof(head.sequence === row.sequence && JSON.parse(row.checkpoint).reads === row.sequence);
  return head;
}

// A stale v5 handle must not write after another process enrolls the store.
// This connection alone supplies the function required by the triggers.
function protect(store,capacity,genesis) {
  store.db.exec('CREATE TABLE webhook_enrollment (capacity INTEGER NOT NULL,genesis TEXT NOT NULL)');
  store.run('INSERT INTO webhook_enrollment VALUES (?,?)',capacity,genesis.digest);
  for (const table of ['webhook_enrollment','watches','watch_configs','manual_checks','delivery_routes','events','emitted','outbox']) {
    for (const op of ['INSERT','UPDATE','DELETE']) {
      store.db.exec(`CREATE TRIGGER fence_${table}_${op} BEFORE ${op} ON ${table}
        BEGIN SELECT webhook_writer(); END`);
    }
  }
  markJournal(store);
}

export function openWebhookJournal(config) {
  requireProof(config && !unknownOptions(config,options));
  const {path,sourceId,subscriptionId,capacity,keyId,key,binding,witness,authorize,
    enroll=false,now=Date.now,requestsPerMinute} = config;
  const genesis = webhookJournalGenesis(config);
  requireProof(typeof path === 'string' && isAbsolute(path) && typeof enroll === 'boolean' &&
    typeof now === 'function' && typeof authorize === 'function' &&
    typeof witness?.read === 'function' && typeof witness.compareAndSet === 'function');
  const file = lstatSync(path,{bigint:true});
  requireProof(file.isFile() && file.nlink === 1n);
  let closed = false, writing = false, fence, head, latest;
  function read() {
    const current = lstatSync(path,{bigint:true});
    requireProof(!closed && file.dev === current.dev && file.ino === current.ino && current.nlink === 1n);
    const ticket = JSON.parse(canonical(synchronous(witness.read())));
    requireProof(ticket && Object.keys(ticket).length === 6 && ticket.binding === binding &&
      hash(ticket.fence) && (!fence || ticket.fence === fence) && hash(ticket.consumer) &&
      Number.isSafeInteger(ticket.revision) && ticket.revision >= 0 && headValid(ticket.head,capacity) &&
      (ticket.pending === null || (headValid(ticket.pending,capacity) &&
        ticket.pending.sequence === ticket.head.sequence+1)));
    // Compare the live principal, owner and local consumer seal against
    // the independently retained authority and progress record.
    requireProof(same(synchronous(authorize()),{binding,fence:ticket.fence,consumer:ticket.consumer}));
    requireProof(!latest || ticket.revision > latest.revision || same(ticket,latest));
    latest = ticket;
    fence ??= ticket.fence;
    return ticket;
  }
  function advance(ticket,nextHead,pending) {
    const next = {...ticket,head:nextHead,pending,revision:ticket.revision+1};
    requireProof(Number.isSafeInteger(next.revision) &&
      synchronous(witness.compareAndSet(structuredClone(ticket),structuredClone(next))) === true &&
      same(read(),next));
    return next;
  }
  function authorized() {
    const ticket = read();
    requireProof(ticket.pending === null && same(ticket.head,head));
    return ticket;
  }
  function admit(append) {
    let prepared;
    const result = store.transaction(()=>{
      const before = authorized();
      let outcome;
      writing = true;
      try { outcome = append(); } finally { writing = false; }
      if (outcome === 'accepted') {
        requireProof(Number.isSafeInteger(before.revision+2));
        const row = store.one(rows,subscriptionId,head.sequence);
        const next = extend(head,row,subscriptionId);
        // No success or projection while the independent ticket is pending.
        prepared = advance(before,head,next);
      } else {
        requireProof(same(authorized(),before));
      }
      return outcome;
    });
    // COMMIT with synchronous=FULL precedes publication, including on retry.
    if (prepared) head = advance(prepared,prepared.pending,null).head;
    return result;
  }
  const store = journalStore(path,capacity,enroll,admit);
  try {
    store.db.function('webhook_writer',()=>{requireProof(writing);return 1;});
    const runtime = {store,now,sources:new Map([[sourceId,null]])};
    const server = createWebhookSource({runtime,sourceId,subscriptionId,keyId,key,requestsPerMinute});
    store.transaction(()=>{
      const ticket = read();
      head = replay(store,config,genesis,ticket.head);
      if (enroll) {
        requireProof(head.sequence === 0 && ticket.pending === null && same(ticket.head,head));
        protect(store,capacity,genesis);
      } else {
        const fixed = store.one('SELECT * FROM webhook_enrollment');
        requireProof(fixed?.capacity === capacity && fixed.genesis === genesis.digest);
        if (ticket.pending) {
          // No ACK or projection can have escaped an unfinished prepare.
          // Resolve only the exact old prefix or the exact proposed append.
          requireProof(same(head,ticket.head) || same(head,ticket.pending));
          advance(ticket,head,null);
        } else requireProof(same(ticket.head,head));
      }
    });
    let opening,closing;
    return Object.freeze({
      async listen(port=0) {
        requireProof(Number.isSafeInteger(port) && port >= 0 && port <= 65535);
        authorized();
        requireProof(!opening);
        server.listen(port,'127.0.0.1');
        opening = once(server,'listening');
        await opening;
        requireProof(!closed);
        return server.address().port;
      },
      history(page={}) {
        const ticket = authorized();
        requireProof((page.after_sequence ?? 0) <= head.sequence);
        const result = store.history(subscriptionId,page);
        requireProof(same(authorized(),ticket));
        return {...result,proof:digest(ticket)};
      },
      assertCurrent(proof) {
        requireProof(proof === digest(authorized()));
      },
      close() {
        if (closing) return closing;
        closed = true;
        closing = (async()=>{
          await opening?.catch(()=>{});
          if (server.listening) await new Promise(resolve=>server.close(resolve));
          store.close();
        })();
        return closing;
      },
    });
  } catch (error) {
    store.close();
    throw error;
  }
}
