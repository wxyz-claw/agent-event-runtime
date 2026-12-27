import assert from 'node:assert/strict';
import { createHash, createHmac, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { request } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable, Writable } from 'node:stream';
import test from 'node:test';
import { createReceiver, createWebhookSource, deliverOnce, Inbox, serveStdio,
  SubscriptionRuntime, SubscriptionStore } from 'agent-event-runtime';
import { createWebhookSource as fromSources } from 'agent-event-runtime/sources';

const sourceId = 'fixture', keyId = 'fixture-key', consumerId = 'worker';
const raw = Buffer.concat([Buffer.from('private-fixture-only\n'), Buffer.from([0xff, 0, 10])]);
const listen = async server => {
  assert.equal(server.listening, false);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return server.address().port;
};
const close = server => new Promise(resolve => server.close(resolve));

async function subscribe(runtime, deadline_ms) {
  const messages = [
    {id:1,method:'initialize',params:{protocolVersion:'2025-11-25',capabilities:{},clientInfo:{name:'fixture',version:'1'}}},
    {method:'notifications/initialized'},
    {id:2,method:'tools/call',params:{name:'subscribe_events',arguments:{
      source_id:sourceId,consumer_id:consumerId,request_id:'fixture-request',deadline_ms}}},
  ].map(message => JSON.stringify({jsonrpc:'2.0',...message}) + '\n');
  let text = '';
  const output = new Writable({write(chunk, _, done) { text += chunk; done(); }});
  await serveStdio(runtime, {input:Readable.from(messages),output});
  const {result} = JSON.parse(text.trim().split('\n').at(-1));
  assert.equal(result.isError, false);
  return result.structuredContent.subscription_id;
}

async function fixture(t, {requestsPerMinute = 60, maxEventsPerSubscription = 100} = {}) {
  const dir = await mkdtemp(join(tmpdir(),'generated-hook-'));
  const key = randomBytes(32), routes = new Map([[consumerId,{}]]);
  const h = {dir,routes,time:1_700_000_000_000,now:() => h.time};
  t.after(async () => {
    if (h.server?.listening) await close(h.server);
    h.store?.close();
    await rm(dir,{recursive:true,force:true});
  });
  h.open = async () => {
    if (h.server) { await close(h.server); h.store.close(); }
    h.store = new SubscriptionStore(join(dir,'runtime.sqlite'),{maxEventsPerSubscription,leaseMs:10});
    h.runtime = new SubscriptionRuntime({store:h.store,sources:new Map([[sourceId,null]]),routes,now:h.now});
    h.id ??= await subscribe(h.runtime,h.time + 600_000);
    h.server = createWebhookSource({runtime:h.runtime,sourceId,subscriptionId:h.id,keyId,key,requestsPerMinute});
    h.port = await listen(h.server);
  };
  await h.open();
  // Sign as an independent sender, never through the implementation under test.
  h.send = (id, body = raw, {stamp = h.time, target = h.id, source = sourceId, signed = body, headers = {}} = {}) => {
    const prefix = ['agent-event-source-v1',source,target,keyId,id,stamp,''].join('\n');
    const mac = createHmac('sha256',key).update(prefix).update(signed).digest('hex');
    return new Promise((resolve,reject) => {
      const req = request({host:'127.0.0.1',port:h.port,agent:false,method:'POST',path:'/events',
        signal:AbortSignal.timeout(5000),headers:{'content-length':body.length,'x-event-id':id,
          'x-event-key-id':keyId,'x-event-timestamp':String(stamp),'x-event-signature':mac,...headers}}, res => {
        res.on('error',reject).on('end',() => resolve(res.statusCode)).resume();
      });
      req.on('error',reject).end(body);
    });
  };
  return h;
}

test('signed binary occurrence survives restart and reaches one durable outbound inbox', async t => {
  assert.equal(createWebhookSource,fromSources);
  const h = await fixture(t);
  const id = 'fixture:1';
  assert.equal(await h.send(id),202);
  const [event] = h.runtime.history(h.id).events;
  assert.equal(event.kind,'emitted');
  assert.deepEqual(event.evidence.observation,{snapshot_digest:createHash('sha256').update(raw).digest('hex'),
    snapshot_bytes:raw.length,history_complete:false});
  assert.ok(!JSON.stringify(event).includes('private-fixture-only'));
  await h.open();
  h.time += 1_000;
  assert.equal(await h.send(id),200);
  assert.equal(await h.send(id,Buffer.from(raw.toString())),409);
  assert.deepEqual(h.runtime.history(h.id).events,[event]);
  assert.equal(h.runtime.get(h.id).delivery.pending,1);

  const inbox = new Inbox(join(h.dir,'inbox.sqlite')), key = randomBytes(32);
  const server = createReceiver({inbox,consumerId,keys:new Map([['out',key]]),now:h.now});
  try {
    const port = await listen(server);
    h.routes.set(consumerId,{url:'http://127.0.0.1:'+port+'/inbox',keyId:'out',key});
    assert.equal((await deliverOnce(h.store,h.routes,{now:h.now})).accepted,true);
    assert.equal(inbox.status(consumerId,event.event_id).state,'queued');
    assert.equal(await deliverOnce(h.store,h.routes,{now:h.now}),null);
    assert.equal(h.store.prune(h.time,0).events,1);
    assert.equal(await h.send(id),200);
    assert.equal(h.runtime.get(h.id).sequence,1);
  } finally { if (server.listening) await close(server); inbox.close(); }
});

test('outbox write failure and busy lease cannot acknowledge an uncommitted occurrence', async t => {
  const h = await fixture(t);
  h.store.db.exec("CREATE TEMP TRIGGER fixture_abort BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT,'fixture'); END");
  assert.equal(await h.send('one'),503);
  for (const table of ['events','emitted','outbox']) assert.equal(h.store.one('SELECT count(*) n FROM '+table).n,0);
  await h.open();
  h.time += 11;
  assert.equal(await h.send('one'),202);
  assert.ok(h.store.claimObservation(h.time,{subscriptionId:h.id,force:true}));
  assert.equal(await h.send('two'),503);
  h.time += 11;
  assert.equal(await h.send('two'),202);
  assert.equal(h.runtime.get(h.id).sequence,2);
});

test('raw bytes, signed target, attempt freshness and unambiguous headers are required', async t => {
  const h = await fixture(t);
  for (const change of [{source:'wrong'},{target:'other'},{signed:Buffer.from(raw.toString())},
    {stamp:h.time-300_001},{stamp:h.time+300_001},{headers:{'x-event-id':'other'}},
    {headers:{'x-event-signature':''}},{headers:{'x-event-key-id':'wrong'}}]) {
    assert.equal(await h.send('one',raw,change),401);
  }
  for (const status of [await h.send('a'.repeat(129)),await h.send('invalid/id'),await h.send('one',Buffer.alloc(0)),
    await h.send('one',raw,{headers:{'content-encoding':'gzip'}}),await h.send('one',Buffer.alloc(65_537)),
    await h.send('one',raw,{headers:{'x-event-id':['one','one']}})]) {
    assert.ok(status >= 400 && status < 500);
  }
  assert.equal(h.runtime.get(h.id).sequence,0);
  assert.equal(await h.send('x'.repeat(128),Buffer.alloc(65_536)),202);
});

test('rate limit defers new work before storage', async t => {
  const h = await fixture(t,{requestsPerMinute:1});
  assert.equal(await h.send('one'),202);
  assert.equal(await h.send('two'),429);
  assert.equal(h.runtime.get(h.id).sequence,1);
  h.time += 60_000;
  assert.equal(await h.send('two'),202);
});

test('paused, canceled, expired and saturated subscriptions cannot accept new work', async t => {
  const h = await fixture(t);
  assert.equal(await h.send('one'),202);
  h.runtime.pause(h.id,1);
  assert.equal(await h.send('two'),503);
  h.runtime.cancel(h.id);
  assert.equal(await h.send('one'),200);
  assert.equal(await h.send('two'),410);
  const expired = await fixture(t);
  expired.time += 600_000;
  assert.equal(await expired.send('late'),410);
  const full = await fixture(t,{maxEventsPerSubscription:2});
  assert.equal(await full.send('one'),202);
  assert.equal(await full.send('two'),503);
  assert.equal(full.runtime.get(full.id).state,'active');
  assert.equal(await full.send('one'),200);
  const claim = full.store.claimDelivery(full.time);
  full.store.finishDelivery(claim,{accepted:true,code:'accepted',now:full.time});
  full.store.prune(full.time,0);
  assert.equal(await full.send('two'),202);
});

test('an uncertain response after commit preserves one occurrence across retry and restart', async t => {
  const h = await fixture(t);
  const commit = h.store.acceptPush.bind(h.store);
  h.store.acceptPush = (...args) => { commit(...args); throw Error('synthetic lost result'); };
  assert.equal(await h.send('lost'),503);
  await h.open();
  assert.deepEqual(await Promise.all([h.send('lost'),h.send('lost')]),[200,200]);
  assert.deepEqual((await Promise.all([h.send('next'),h.send('next')])).sort(),[200,202]);
  assert.equal(h.runtime.get(h.id).delivery.pending,2);
});

test('a binding cannot displace a scheduled reader or accept volatile storage', async t => {
  const h = await fixture(t);
  const config = {runtime:h.runtime,sourceId,subscriptionId:h.id,keyId,key:randomBytes(32)};
  for (const patch of [{key:randomBytes(31)},{requestsPerMinute:0},{sourceId:'absent'},{ extra:true }]) {
    assert.throws(() => createWebhookSource({...config,...patch}),/invalid_webhook_source/);
  }
  const memory = new SubscriptionStore(':memory:');
  try {
    const runtime = new SubscriptionRuntime({store:memory,sources:h.runtime.sources,routes:h.routes});
    assert.throws(() => createWebhookSource({...config,runtime}),/invalid_webhook_source/);
  } finally { memory.close(); }
  // Another worker with a conflicting registration resumed this subscription as a poll reader.
  h.runtime.pause(h.id,1);
  h.runtime.sources.set(sourceId,async () => {});
  h.runtime.resume(h.id,2);
  h.runtime.sources.set(sourceId,null);
  assert.throws(() => createWebhookSource(config),/invalid_webhook_source/);
  assert.equal(await h.send('one'),503);
  assert.equal(h.runtime.get(h.id).next_read_ms,h.time);
  assert.equal(h.runtime.get(h.id).sequence,0);
});

test('freshness and deadline are checked when the writer becomes available', async t => {
  const h = await fixture(t);
  const commit = h.store.acceptPush.bind(h.store);
  h.store.acceptPush = (...args) => { h.time++; return commit(...args); };
  assert.equal(await h.send('edge',raw,{stamp:h.time-300_000}),401);
  assert.equal(h.runtime.get(h.id).sequence,0);
  assert.equal(await h.send('edge'),202);
  h.time = h.runtime.get(h.id).deadline_ms - 1;
  assert.equal(await h.send('late'),410);
  assert.deepEqual(h.runtime.history(h.id).events.map(event => event.kind),['emitted']);
});
