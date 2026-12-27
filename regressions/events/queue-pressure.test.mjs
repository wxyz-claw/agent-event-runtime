import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import test from 'node:test';
import {EventError,SourceDeferredError,canonicalDigest} from '../../src/events-mcp/index.mjs';
import {setup,syntheticSource,record} from './helpers.mjs';

// A small committed backlog plus a large single observation exercises the
// real global limit without a thousand fsyncs or an alternate test limit.
const binding=canonicalDigest(['sample-v1','synthetic','alpha','account-a']);
async function pressure(t,{peers=1,old=1,extra=1000,shared=false,unbound=false}={}){
 const seen=[],source=syntheticSource({startedAt:0}),n={reads:0};
 const principal=scope=>scope==='alpha'?binding:canonicalDigest(['sample-v1','synthetic',scope,'account-a']);
 if(!shared)source.scopes=['alpha'];
 source.authorize=async scope=>({pendingBinding:principal(scope)});
 source.pendingBinding=(scope,checkpoint)=>checkpoint?.contract===source.contract && checkpoint.scope===scope?checkpoint.binding:null;
 if(unbound)delete source.pendingBinding;
 let rows=[],page=0;
 source.snapshot=async(scope,{subscriptions})=>{
  n.reads++;
  const batch=shared && (scope==='alpha'?page===1:page===2)?[]:rows;
  return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,batch])),
    checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:source.contract,scope,binding:principal(scope),page}]))};
 };
 const h=setup(t,{sources:[source],sessionMs:null,maxTtlMs:86400000,post:async(url,_headers,body)=>{
  if(JSON.parse(body).type==='verification')return{ok:true,status:200,body};
  seen.push({url,body});return h.answer?h.answer():{ok:true,status:204};
 }});
 for(let i=0;i<peers;i++){
  const params=h.params();params.ttlMs=86400000;params.delivery.url+='/'+i;
  await h.engine.subscribe(params);
 }
 if(shared)await h.engine.subscribe(h.params('created','beta'));
 await h.engine.tick();
 page=1;rows=Array.from({length:old},(_,i)=>record('old-'+i,i));
 h.engine.deliveryBudget.remaining=0;
 assert.deepEqual(await h.engine.wakeSource(source.id,'alpha'),{outcome:'committed'});
 if(shared)await h.engine.wakeSource(source.id,'beta');
 page=2;rows=Array.from({length:extra},(_,i)=>record('new-'+i,i));
 h.advance(60000);
 return Object.assign(h,{source,seen,n,disk:()=>JSON.parse(readFileSync(h.store.path)).subscriptions,
  wake:()=>h.engine.wakeSource(source.id,'alpha')});
}

test('pending overflow rolls back the whole observation and drains only durable work fairly',async t=>{
 const h=await pressure(t,{peers:5,old:10,extra:191});
 const prior=h.disk(),ids=new Set(prior.flatMap(s=>s.pending.map(p=>p.event.eventId)));
 await h.engine.tick();
 const after=h.disk();
 assert.equal(h.seen.length,20);
 assert.equal(new Set(h.seen.map(p=>p.url)).size,5);
 assert.ok(h.seen.every(({body})=>ids.delete(JSON.parse(body).eventId)));
 for(const [i,sub] of after.entries()){
  assert.deepEqual(sub.records,prior[i].records);
  assert.deepEqual(sub.checkpoint,prior[i].checkpoint);
  assert.equal(sub.sequence,10);
  assert.equal(sub.pending.length,6);
  assert.equal(sub.failures,1);
 }
 assert.equal(h.engine.status().sources[0].coverage,'gap_review_required');
 h.restart();
 const reads=h.n.reads;
 await h.engine.tick();assert.equal(h.n.reads,reads);
 h.advance(60000);await h.engine.tick();
 assert.ok(h.disk().every(s=>s.checkpoint.page===2 && !s.failures));
 assert.equal(new Set(h.seen.map(p=>JSON.parse(p.body).eventId)).size,h.seen.length);
});

test('a full but admissible projection commits exactly at the queue boundary',async t=>{
 const h=await pressure(t,{old:1,extra:999});
 h.engine.deliveryBudget.remaining=1;
 assert.deepEqual(await h.wake(),{outcome:'committed'});
 assert.equal(h.disk()[0].checkpoint.page,2);
 assert.equal(h.disk()[0].pending.length,999);
});

test('capacity retries retain identical bytes across restart and a settled ACK stays removed',async t=>{
 const h=await pressure(t);
 h.answer=()=>{throw Error('unknown');};
 h.engine.deliveryBudget.remaining=1;
 assert.deepEqual(await h.wake(),{outcome:'deferred'});
 assert.equal(h.disk()[0].pending[0].attempts,1);
 h.restart();h.advance(60000);h.answer=null;
 await h.engine.tick();assert.equal(h.seen.length,2);
 assert.deepEqual(h.seen[1],h.seen[0]);
 h.restart();h.advance(60000);await h.engine.tick();
 assert.equal(h.disk()[0].checkpoint.page,2);
 assert.equal(h.seen.filter(p=>p.body===h.seen[0].body).length,2);
});

test('a successful login or a source budget error cannot authorize a pressure drain',async t=>{
 const legacy=await pressure(t,{unbound:true});await legacy.engine.tick();
 assert.equal(legacy.seen.length,0);assert.ok(legacy.disk()[0].readRetryAt>legacy.now()+60000);
 for(const setupSource of [
  s=>{delete s.pendingBinding;},
  s=>{s.authorize=async()=>true;},
  s=>{s.authorize=async()=>({pendingBinding:canonicalDigest(['some-other-account'])});},
  s=>{s.pendingBinding=async()=>{throw Error('unavailable');};},
  s=>{s.snapshot=async()=>{throw new EventError(-32015,'state_budget_exhausted');};},
  s=>{const read=s.snapshot;s.snapshot=async(...args)=>{
    const result=await read(...args);
    Object.values(result.checkpoints)[0].binding=canonicalDigest(['changed']);
    return result;
  };}
 ]){
  const h=await pressure(t);
  setupSource(h.source);await h.engine.tick();
  const [sub]=h.disk();
  assert.equal(h.seen.length,0);assert.equal(sub.checkpoint.page,1);
  assert.equal(sub.pending[0].attempts,0);assert.ok(sub.readRetryAt>h.now()+60000);
 }
});

test('quiescence and a smaller page after an account switch cannot unlock held events',async t=>{
 const h=await pressure(t,{old:2});
 h.engine.deliveryBudget.remaining=1;await h.wake();
 assert.equal(h.seen.length,1);
 h.restart();h.advance(60000);h.engine.quiesceScans();await h.engine.tick();
 assert.equal(h.seen.length,1);
 const other=canonicalDigest(['changed']);
 h.source.authorize=async()=>({pendingBinding:other});
 h.source.snapshot=async(scope,{subscriptions:[sub]})=>({complete:true,bySubscription:{[sub.id]:[]},
  checkpoints:{[sub.id]:{contract:h.source.contract,scope,binding:other,page:3}}});
 h.restart();await h.engine.tick();
 assert.equal(h.seen.length,1);
 assert.equal(h.disk()[0].checkpoint.binding,binding);
 assert.equal(h.disk()[0].pending.length,1);
});

test('an intervening authorization or quiesce fences the next attempt and keeps the ACK',async t=>{
 for(const signal of ['deny','replace','stop']){
  const h=await pressure(t,{old:2});
  h.answer=async()=>{
   if(signal==='stop')h.engine.quiesceScans();
   else if(signal==='replace'){
    h.source.authorize=async()=>({pendingBinding:canonicalDigest(['other'])});
    await h.engine.authorize(h.source,'alpha');
   }else{
    h.source.authorize=async()=>{throw new EventError(-32012,'scope_forbidden');};
    await assert.rejects(h.engine.authorize(h.source,'alpha'));
   }
   return{ok:true,status:204};
  };
  await h.engine.tick();
  const [sub]=h.disk();
  assert.equal(h.seen.length,1);assert.equal(sub.pending.length,1);
  assert.notEqual(sub.pending[0].event.eventId,JSON.parse(h.seen[0].body).eventId);
  if(signal==='deny')assert.equal(sub.blocked,true);
 }
});

test('capacity rollback preserves independent failure evidence and deferral',async t=>{
 const h=await pressure(t,{peers:3});
 h.source.independentSubscriptions=true;
 const [deferred,failed]=h.disk(),read=h.source.snapshot;
 h.source.snapshot=async(...args)=>{
  const result=await read(...args);
  for(const {id} of [deferred,failed]){delete result.bySubscription[id];delete result.checkpoints[id];}
  return{...result,complete:false,failures:new Map([[deferred.id,new SourceDeferredError()],
    [failed.id,new EventError(-32015,'reader_unavailable')]])};
 };
 await h.engine.tick();
 const [waiting,unavailable,eligible]=h.disk();
 assert.deepEqual(waiting,deferred);
 assert.equal(unavailable.lastFailure.stage,'snapshot');
 assert.equal(unavailable.pending.length,1);assert.equal(eligible.pending.length,0);
 assert.equal(eligible.checkpoint.page,1);assert.equal(h.seen.length,1);
});

test('persistent 503s keep backoff and stop at the dead letter until exact redrive',async t=>{
 const h=await pressure(t);
 h.answer=()=>({ok:false,status:503});
 for(let i=1;i<=8;i++){
  await h.engine.tick();assert.equal(h.seen.length,i);
  const [sub]=h.disk(),[item]=sub.pending;
  assert.equal(item.attempts,i);assert.equal(sub.checkpoint.page,1);
  if(i===8)break;
  assert.ok(item.nextAttempt>h.now());
  h.restart();await h.engine.tick();assert.equal(h.seen.length,i);
  h.advance(Math.max(item.nextAttempt,sub.readRetryAt)-h.now());
 }
 const [handle]=h.engine.deadLetters();assert.equal(handle.attempts,8);
 h.restart();h.advance(60000);await h.engine.tick();assert.equal(h.seen.length,8);
 await h.engine.redriveDelivery(handle);h.answer=null;
 h.advance(h.disk()[0].readRetryAt-h.now());await h.engine.tick();
 assert.equal(h.seen.length,9);assert.ok(h.seen.every(p=>p.body===h.seen[0].body));
 assert.equal(h.disk()[0].pending.length,0);
});

test('a batch too large for an empty queue keeps its cursor and normal backoff',async t=>{
 const h=await pressure(t,{old:0,extra:1001});
 await h.engine.tick();
 assert.equal(h.seen.length,0);assert.equal(h.disk()[0].checkpoint.page,1);
 assert.ok(h.disk()[0].readRetryAt>h.now()+60000);
});

test('a failed pressure commit stops before the first callback',async t=>{
 const h=await pressure(t),save=h.store.save.bind(h.store);
 h.store.save=()=>{if(h.store.state.subscriptions[0].failures)throw Error('fault');save();};
 await assert.rejects(h.engine.tick(),{data:{reason:'storage_uncertain_restart_required'}});
 assert.equal(h.seen.length,0);assert.equal(h.disk()[0].pending.length,1);
});

test('a peer beyond one pressure budget gets a turn across restart',async t=>{
 const h=await pressure(t,{peers:25,old:3,extra:40});
 await h.engine.tick();assert.equal(new Set(h.seen.map(p=>p.url)).size,20);
 h.restart();h.advance(60000);await h.engine.tick();
 assert.equal(new Set(h.seen.map(p=>p.url)).size,25);
 assert.equal(new Set(h.seen.map(p=>p.body)).size,40);
});

test('capacity held in a different scope schedules a retry without borrowing its authority',async t=>{
 const h=await pressure(t,{shared:true});
 h.engine.deliveryBudget.remaining=20;
 assert.deepEqual(await h.wake(),{outcome:'deferred'});
 assert.equal(h.seen.length,0);
 const [alpha,beta]=h.disk();
 assert.equal(alpha.readRetryAt,h.now()+60000);assert.equal(alpha.checkpoint.page,1);
 assert.equal(beta.pending.length,1);assert.equal(beta.failures,0);
 await h.engine.tick();assert.equal(h.seen.length,1);
 assert.equal(JSON.parse(h.seen[0].body).data.scope_id,'beta');
 h.restart();h.advance(60000);await h.engine.tick();
 assert.equal(h.disk()[0].checkpoint.page,2);
});

test('a concurrent same-principal enrollment defers the stale read without a failure penalty',async t=>{
 const h=await pressure(t),read=h.source.snapshot;
 h.source.snapshot=async(...args)=>{
  h.source.snapshot=read;
  const peer=h.params();peer.delivery.url+='/new';
  await h.engine.subscribe(peer);return read(...args);
 };
 assert.deepEqual(await h.wake(),{outcome:'deferred'});
 const [first]=h.disk();
 assert.equal(first.failures,0);assert.equal(first.checkpoint.page,1);
 assert.equal(h.seen.length,0);
 await h.engine.tick();
 assert.equal(h.seen.length,1);
 assert.equal(h.disk()[0].checkpoint.page,1);
});

test('tied retry scopes beyond the shared budget make progress after restart',async t=>{
 const scopes=Array.from({length:21},(_,i)=>'peer'+i);
 const principal=scope=>canonicalDigest(['sample-v1','synthetic',scope,'account-a']);
 let rows=[],page=0;
 const source={...syntheticSource({startedAt:0}),scopes,
  authorize:async scope=>({pendingBinding:principal(scope)}),
  pendingBinding:(scope,cp)=>cp.scope===scope?cp.binding:null,
  async snapshot(scope,{subscriptions:[sub]}){
   return{complete:true,bySubscription:{[sub.id]:rows},
    checkpoints:{[sub.id]:{contract:this.contract,scope,binding:principal(scope),page}}};
  }};
 const h=setup(t,{sources:[source]});
 for(const scope of scopes)await h.engine.subscribe(h.params('created',scope));
 await h.engine.tick();
 page=1;rows=Array.from({length:3},(_,i)=>record('old-'+i,i));
 h.engine.deliveryBudget.remaining=0;
 for(const scope of scopes)assert.deepEqual(await h.engine.wakeSource(source.id,scope),{outcome:'committed'});
 const prior=new Set(h.store.state.subscriptions.flatMap(s=>s.pending.map(p=>p.event.eventId)));
 assert.equal(prior.size,63);
 page=2;rows=Array.from({length:980},(_,i)=>record('new-'+i,i));
 h.advance(60000);await h.engine.tick();
 assert.equal(h.deliveries.length,20);
 assert.equal(new Set(h.deliveries.map(p=>p.event.data.scope_id)).size,20);
 h.restart();h.advance(60000);await h.engine.tick();
 assert.equal(h.deliveries.length,40);
 assert.ok(h.deliveries.every(p=>prior.delete(p.event.eventId)));
 assert.equal(new Set(h.deliveries.map(p=>p.event.data.scope_id)).size,21);
 assert.ok(h.store.state.subscriptions.every(s=>s.checkpoint.page===1 && s.pending.length<3));
});
