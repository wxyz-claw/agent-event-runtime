// Fabricated fixtures only. No browser, network transport or private runtime.
// Run: node --test regressions/events/interrupted-batch.test.mjs (also included in npm test).
// Complements lifecycle tests with three-event batches, real receipt storage,
// exact retry envelopes, on-disk outcomes and restart after injected faults.
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {join} from 'node:path';
import {setup,SECRET,record,deferred} from './helpers.mjs';
import {createCatalog,createDeliveredEvents} from '../../src/events-mcp/index.mjs';
import {EventError} from '../../src/events-mcp/webhook.mjs';

const catalog=createCatalog([{id:'synthetic',recordType:'record'}]);
const {DeliveredEvents,deliveryReceipt}=createDeliveredEvents(catalog);

function batchTest(name,operation){
 test(name,{timeout:10000},async t=>{
 const releases=[],work=[];
 // Drain in-flight fake callbacks before setup's hook removes temporary state,
 // including when an assertion fails while an acknowledgement is held.
 t.after(async()=>{for(const release of releases)release();await Promise.allSettled(work);});
 let h,receipts,rows=[],post=async()=>({ok:true,status:200,body:'{}'}),retain=(sub,event,at)=>receipts.retain(deliveryReceipt(sub,event,at));
 const attempts=[],source={id:'synthetic',recordType:'record',scopeKey:'scope_id',scopes:['1'],pollMs:60000,contract:'synthetic_interrupted_batch_v1',
  async authorize(){},async snapshot(_scope,{subscriptions}){return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,structuredClone(rows)])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:source.contract}]))};}};
 h=setup(t,{sources:[source],retainDelivery:(...args)=>retain(...args),post:async(_url,_headers,body)=>{
  const event=JSON.parse(body);if(event.type==='verification')return{ok:true,status:200,body};
  attempts.push({event,body});return post(event);
 }});
 const reopenReceipts=()=>{receipts=new DeliveredEvents(h.store,{now:h.now});receipts.reconcilePending(h.engine);};reopenReceipts();
 const params={name:'synthetic.record.changed',arguments:{scope_id:'1'},delivery:{mode:'webhook',url:'https://synthetic.example.test',secret:SECRET},ttlMs:7200000};
 const disk=()=>JSON.parse(readFileSync(join(h.directory,'state.json'),'utf8'));
 const pending=()=>disk().subscriptions[0]?.pending??[];
 const startBatch=()=>{rows=['101','102','103'].map(id=>record(id,'Synthetic version '+id));h.advance(60000);const pending=h.engine.tick();work.push(pending);return pending;};
 const resume=async()=>{h.restart();reopenReceipts();rows=[];h.advance(60000);await h.engine.tick();};
 const holdFirst=async()=>{
  const entered=deferred(),released=deferred(),release=()=>released.resolve();releases.push(release);
  post=async event=>{if(event.data.record_id==='101'){entered.resolve();await released.promise;}return{ok:true,status:200};};
  const pending=startBatch();
  await Promise.race([entered.promise,pending.then(()=>{throw Error('Synthetic batch ended before its first callback');})]);
  return{work:pending,release};
 };
 await h.engine.subscribe(params);await h.engine.tick();
 await operation({h,source,params,attempts,disk,pending,startBatch,resume,holdFirst,receipts:()=>receipts,
  setPost:fn=>{post=fn;},setRetain:fn=>{retain=fn;}});
 });
}

for(const phase of ['before','after'])batchTest('middle receipt write fails '+phase+' durable sidecar',async r=>{
 let failed=false;
 r.setRetain((sub,event,at)=>{
  if(event.data.record_id==='102'&&!failed){failed=true;if(phase==='after')r.receipts().retain(deliveryReceipt(sub,event,at));throw Error('Synthetic receipt interruption');}
  r.receipts().retain(deliveryReceipt(sub,event,at));
 });
 await assert.rejects(r.startBatch(),/Synthetic receipt interruption/);
 assert.deepEqual(r.attempts.map(a=>a.event.data.record_id),['101','102']);
 const queued=r.pending().map(p=>p.event);
 assert.deepEqual(queued.map(e=>e.data.record_id),['102','103']);
 assert.ok(r.receipts().find(r.attempts[0].event.eventId));
 assert.equal(!!r.receipts().find(r.attempts[1].event.eventId),phase==='after');
 const confirmed=r.receipts().find(r.attempts[1].event.eventId)?.confirmedAt;
 await r.resume();
 assert.deepEqual(r.attempts.map(a=>a.event.data.record_id),phase==='before'?['101','102','102','103']:['101','102','103']);
 if(phase==='before')assert.equal(r.attempts[1].body,r.attempts[2].body);
 assert.deepEqual(r.attempts.slice(2).map(a=>a.event),phase==='before'?queued:queued.slice(1));
 assert.equal(r.pending().length,0);assert.equal(r.receipts().entries.length,3);
 if(confirmed)assert.equal(r.receipts().find(r.attempts[1].event.eventId).confirmedAt,confirmed);
 const count=r.attempts.length;r.h.advance(60000);await r.h.engine.tick();assert.equal(r.attempts.length,count);
});

for(const phase of ['before','after'])batchTest('middle outbox persistence fails '+phase+' rename',async r=>{
 const save=r.h.store.save.bind(r.h.store);let interrupted=false;
 r.h.store.save=()=>{
  const second=r.attempts.find(a=>a.event.data.record_id==='102');
  const removed=second&&r.receipts().find(second.event.eventId)&&!r.h.store.state.subscriptions[0].pending.some(p=>p.event.eventId===second.event.eventId);
  if(removed&&!interrupted){interrupted=true;if(phase==='after')save();throw Error('Synthetic outbox interruption');}save();
 };
 await assert.rejects(r.startBatch(),{data:{reason:'storage_uncertain_restart_required'}});
 assert.deepEqual(r.attempts.map(a=>a.event.data.record_id),['101','102']);
 for(const attempted of r.attempts)assert.ok(r.receipts().find(attempted.event.eventId),'an acknowledged item removed from disk must have a durable receipt');
 const queued=r.pending().map(p=>p.event);assert.deepEqual(queued.map(e=>e.data.record_id),phase==='before'?['102','103']:['103']);
 await r.resume();assert.deepEqual(r.attempts.slice(2).map(a=>a.event),queued.slice(-1));
 assert.equal(r.pending().length,0);assert.equal(r.receipts().entries.length,3);
});

batchTest('middle transient callback failure survives source absence and restart',async r=>{
 let failed=false;r.setPost(event=>{if(event.data.record_id==='102'&&!failed){failed=true;return{ok:false,status:503};}return{ok:true,status:200};});
 await r.startBatch();const queued=r.pending().map(p=>p.event);assert.deepEqual(queued.map(e=>e.data.record_id),['102']);
 assert.deepEqual(r.attempts.map(a=>a.event.data.record_id),['101','102','103']);
 await r.resume();assert.deepEqual(r.attempts.at(-1).event,queued[0]);assert.equal(r.attempts[1].body,r.attempts[3].body);
 assert.equal(r.pending().length,0);assert.equal(r.receipts().entries.length,3);
 assert.ok(r.attempts.every(a=>a.event.data.change_type==='created'));
});

batchTest('scan quiescence rejects cancellation until a multi-event outbox drains',async r=>{
 const {work,release}=await r.holdFirst();r.h.engine.quiesceScans();
 assert.equal(r.pending().length,3);await assert.rejects(r.h.engine.unsubscribe(r.params),{data:{reason:'outbox_drain_required'}});
 release();await work;assert.deepEqual(r.attempts.map(a=>a.event.data.record_id),['101','102','103']);
 assert.equal(r.pending().length,0);assert.equal(r.receipts().entries.length,3);
});

batchTest('access revocation preserves the unprocessed batch while retaining its in-flight acknowledgement',async r=>{
 const {work,release}=await r.holdFirst();
 r.source.authorize=async()=>{throw new EventError(-32012,'Synthetic denied scope');};await r.h.engine.list();release();await work;
 assert.deepEqual(r.attempts.map(a=>a.event.data.record_id),['101']);
 assert.ok(r.receipts().find(r.attempts[0].event.eventId));const queued=r.pending().map(p=>p.event);
 assert.deepEqual(queued.map(e=>e.data.record_id),['102','103']);const generation=r.disk().subscriptions[0].generation;
 r.source.authorize=async()=>{};r.h.advance(1800000);await r.h.engine.subscribe(r.params);await r.resume();
 assert.equal(r.disk().subscriptions[0].generation,generation);assert.deepEqual(r.attempts.slice(1).map(a=>a.event),queued);
 assert.equal(r.pending().length,0);assert.equal(r.receipts().entries.length,3);
});

batchTest('explicit unsubscribe is durable cancellation and stops the unprocessed batch',async r=>{
 const {work,release}=await r.holdFirst();await r.h.engine.unsubscribe(r.params);
 assert.equal(r.disk().subscriptions.length,0);release();await work;assert.equal(r.attempts.length,1);
 r.h.restart();assert.equal(r.disk().subscriptions.length,0);assert.equal(r.attempts.length,1);
 assert.equal(new DeliveredEvents(r.h.store,{now:r.h.now}).entries.length,0,'a late acknowledgement cannot create a receipt for the durably cancelled generation');
});
