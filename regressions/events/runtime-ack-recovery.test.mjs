// Fabricated owner, sources and callbacks. No external transport or reader.
import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,writeFileSync,readFileSync,rmSync,unlinkSync} from 'node:fs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {openFixture,DeliveredEvents} from './recovery-fixture.mjs';
import fs from 'node:fs';
import {syncBuiltinESMExports} from 'node:module';
import {SECRET,record,setup} from './helpers.mjs';
const fault={data:{reason:'storage_uncertain_restart_required'}};

async function fixture(t,phase='before_outbox_save'){
 const dir=mkdtempSync(join(tmpdir(),'synthetic-ack-recovery-'));
 const state=join(dir,'state'),receipts=join(state,'delivered-events.json');
 const disk=()=>JSON.parse(readFileSync(join(state,'state.json'),'utf8'));
 t.mock.timers.enable({apis:['setTimeout','setInterval','Date'],now:Date.UTC(2026,9,31)});
 let runtime,rows=[],reads=0;const sent=[];
 t.after(()=>{try{runtime?.stop();}finally{rmSync(dir,{recursive:true,force:true});}});
 function open(){
  runtime=openFixture(state);
  const source=runtime.engine.sources.get('synthetic');
  source.authorize=async()=>{};
  source.snapshot=async(_scope,{subscriptions})=>{
   reads++;
   return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,structuredClone(rows)])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:source.contract}]))};
  };
  runtime.engine.post=async(_url,_headers,body)=>{
   const event=JSON.parse(body);if(event.type==='verification')return{ok:true,status:200,body};
   sent.push(event.eventId);
   if(phase==='lease_loss')unlinkSync(runtime.store.lock);
   return{ok:true,status:200,body:'{}'};
  };
 }
 open();
 await runtime.engine.subscribe({name:'synthetic.record.changed',arguments:{scope_id:'alpha'},delivery:{mode:'webhook',url:'https://receiver.example.test',secret:SECRET},ttlMs:3600000});
 t.mock.timers.tick(6000);await runtime.engine.tick();
 rows=[record('123','synthetic v1'),record('124','synthetic v2')];runtime.store.state.subscriptions[0].nextPoll=0;
 const save=runtime.store.save.bind(runtime.store);
 if(phase==='before_outbox_save')runtime.store.save=()=>{
  if(sent.length===1 && runtime.store.state.subscriptions[0].pending.length===1)throw Object.assign(Error('fabricated disk full'),{code:'ENOSPC'});
  save();
 };
 await assert.rejects(runtime.engine.tick(),fault);
 assert.equal(runtime.engine.storageFault,true);
 await assert.rejects(runtime.engine.tick(),fault);
 assert.equal(sent.length,1);
 runtime.stop();runtime=undefined;
 const before=disk();assert.equal(before.subscriptions[0].pending.length,2);
 return{before,disk,sent,receipts,open,get runtime(){return runtime;},reads:()=>reads};
}
test('startup drains only the exact durable callback ACK after outbox save fails',async t=>{
 const f=await fixture(t),before=structuredClone(f.before),calls=f.reads();
 const [first,second]=before.subscriptions[0].pending;
 assert.deepEqual(f.sent,[first.event.eventId]);
 const proof=readFileSync(f.receipts,'utf8');
 f.open();before.subscriptions[0].pending.shift();
 assert.deepEqual(f.disk(),before);
 assert.equal(f.reads(),calls);assert.equal(readFileSync(f.receipts,'utf8'),proof);
 assert.equal(f.runtime.dispositions.status().counts.notified,0);
 await f.runtime.engine.tick();
 assert.deepEqual(f.sent,[first.event.eventId,second.event.eventId]);
 assert.equal(f.disk().subscriptions[0].pending.length,0);
 assert.equal(f.reads(),calls);
});
test('a writer losing its lease in flight fences subsequent work and retains unproven IDs',async t=>{
 const f=await fixture(t,'lease_loss');f.open();
 assert.deepEqual(f.disk(),f.before);assert.equal(f.sent.length,1);
 assert.equal(f.runtime.readDeliveries({}).deliveries.length,0);
});
for(const field of ['generation','version','eventName','confirmedAt','proof'])test('startup refuses to infer transport success from '+field+' ambiguity',async t=>{
 const f=await fixture(t),saved=JSON.parse(readFileSync(f.receipts,'utf8'));
 saved.entries[0][field]=({generation:'synthetic-other-generation',version:'f'.repeat(64),eventName:'synthetic.record.created',confirmedAt:new Date(Date.now()+1000).toISOString(),proof:'parent_callback_observed'})[field];
 writeFileSync(f.receipts,JSON.stringify(saved));
 if(field==='proof')f.open();
 else assert.throws(f.open,{data:{reason:'delivery_receipt_invalid'}});
 assert.deepEqual(f.disk(),f.before);assert.equal(f.sent.length,1);
});

test('directory fsync failure after receipt rename fences stale prune until reopen',t=>{
 const h=setup(t),receipts=new DeliveredEvents(h.store,{now:h.now}),time=new Date(h.now()).toISOString();
 const r={eventId:'synthetic-one',subscriptionId:'synthetic-sub',generation:'synthetic-generation',source:'synthetic',scope:'alpha',recordId:'123',version:'f'.repeat(64),changeType:'created',observedAt:time,confirmedAt:time,proof:'callback_acknowledged'};
 receipts.retain(r);
 const fsync=fs.fsyncSync;
 fs.fsyncSync=fd=>{if(fs.fstatSync(fd).isDirectory())throw Error('fabricated fsync failure');fsync(fd);};
 syncBuiltinESMExports();
 try{assert.throws(()=>receipts.retain({...r,eventId:'synthetic-two'}),/fabricated fsync failure/);}
 finally{fs.fsyncSync=fsync;syncBuiltinESMExports();}
 assert.throws(()=>receipts.prune(()=>false),{data:{reason:'storage_uncertain_restart_required'}});
 h.restart();
 assert.equal(new DeliveredEvents(h.store,{now:h.now}).entries.length,2);
});

test('no transport ACK keeps identical retries bounded across restart; idempotent receiver acts once',async t=>{
 const bodies=[],sink=new Set(),h=setup(t,{sessionMs:null,maxTtlMs:86400000,post:async(_url,_headers,body)=>{
  const event=JSON.parse(body);if(event.type==='verification')return{ok:true,status:200,body};
  bodies.push(body);sink.add(event.eventId);throw Error('synthetic ACK lost');
 }});
 await h.engine.subscribe({...h.params(),ttlMs:86400000});await h.engine.tick();h.rows([record('test','v1')]);h.advance(60000);
 for(let i=0;i<8;i++){
  await h.engine.tick();assert.equal(bodies.length,i+1);
  const [p]=h.store.state.subscriptions[0].pending;assert.equal(p.attempts,i+1);
  if(i===7){assert.equal(p.dead,true);break;}
  const delay=Math.min(3600000,60000*2**i);assert.equal(p.nextAttempt,h.now()+delay);
  if(i===1)h.restart();
  h.advance(delay-1);await h.engine.tick();assert.equal(bodies.length,i+1);
  h.advance(1);
 }
 h.restart();h.advance(3600000);await h.engine.tick();
 assert.equal(bodies.length,8);assert.equal(new Set(bodies).size,1);assert.equal(sink.size,1);
 assert.equal(h.engine.status().sources[0].dead_letters,1);
});

test('post-rename EIO blocks stale pruning, even before directory fsync',t=>{
 const h=setup(t),receipts=new DeliveredEvents(h.store,{now:h.now}),at=new Date(h.now()).toISOString();
 const r={eventId:'test-one',subscriptionId:'test-sub',generation:'test-generation',source:'synthetic',scope:'alpha',recordId:'123',version:'a'.repeat(64),changeType:'created',observedAt:at,confirmedAt:at,proof:'callback_acknowledged'};
 receipts.retain(r);const rename=fs.renameSync;
 fs.renameSync=(from,to)=>{rename(from,to);if(to===receipts.path)throw Error('synthetic post-rename EIO');};
 syncBuiltinESMExports();
 try{assert.throws(()=>receipts.retain({...r,eventId:'test-two'}),/synthetic post-rename EIO/);}
 finally{fs.renameSync=rename;syncBuiltinESMExports();}
 assert.throws(()=>receipts.prune(()=>false),fault);
 h.restart();assert.equal(new DeliveredEvents(h.store,{now:h.now}).entries.length,2);
});

test('only a real matching ACK can strengthen parent proof, with no extension or duplicate on restart',async t=>{
 const f=await fixture(t),saved=JSON.parse(readFileSync(f.receipts,'utf8'));
 const first=saved.entries[0];first.proof='parent_callback_observed';
 writeFileSync(f.receipts,JSON.stringify(saved));t.mock.timers.tick(1000);f.open();
 assert.equal(f.disk().subscriptions[0].pending.length,2);
 const save=f.runtime.store.save.bind(f.runtime.store);
 f.runtime.store.save=()=>{
   if(f.runtime.store.state.subscriptions[0].pending.length===1)throw Error('synthetic outbox fault');
   save();
 };
 await assert.rejects(f.runtime.engine.tick(),fault);f.runtime.stop();
 assert.deepEqual(JSON.parse(readFileSync(f.receipts,'utf8')).entries[0],{...first,proof:'callback_acknowledged'});
 f.open();assert.equal(f.disk().subscriptions[0].pending.length,1);
 await f.runtime.engine.tick();
 assert.deepEqual(f.sent,[first.eventId,first.eventId,f.before.subscriptions[0].pending[1].event.eventId]);
});

for (const changedIdentity of [false,true])test('legacy callback ACK without event name retains subscription binding, changed identity '+changedIdentity,async t=>{
 const f=await fixture(t),saved=JSON.parse(readFileSync(f.receipts,'utf8'));
 const ack=saved.entries[0];delete ack.eventName;
 if(changedIdentity)ack.subscriptionId='sub_'+'a'.repeat(64);
 writeFileSync(f.receipts,JSON.stringify(saved));
 if(changedIdentity){
  assert.throws(f.open,{data:{reason:'delivery_receipt_invalid'}});
  assert.deepEqual(f.disk(),f.before);
 }else{
  const expected=structuredClone(f.before);expected.subscriptions[0].pending.shift();
  f.open();assert.deepEqual(f.disk(),expected);
  await f.runtime.engine.tick();
  assert.deepEqual(f.sent,[ack.eventId,expected.subscriptions[0].pending[0].event.eventId]);
  assert.deepEqual(JSON.parse(readFileSync(f.receipts,'utf8')).entries[0],ack);
 }
});

test('a failed receipt temp open leaves the original envelope retryable without stopping the engine',async t=>{
 const f=await fixture(t),[first,second]=f.before.subscriptions[0].pending.map(p=>p.event);
 f.open();
 const before=f.disk(),open=fs.openSync;
 let faults=0;
 fs.openSync=(path,...options)=>{
  if(String(path).startsWith(f.receipts+'.')&&String(path).endsWith('.tmp')){
   faults++;throw Object.assign(Error('synthetic receipt temp full'),{code:'ENOSPC'});
  }
  return open(path,...options);
 };
 syncBuiltinESMExports();
 try{await assert.rejects(f.runtime.engine.tick(),{code:'ENOSPC'});}
 finally{fs.openSync=open;syncBuiltinESMExports();}
 assert.equal(faults,1);assert.equal(f.runtime.engine.status().storage,'available');
 assert.deepEqual(f.disk().subscriptions[0].pending,before.subscriptions[0].pending);
 assert.deepEqual(f.sent,[first.eventId,second.eventId]);
 await f.runtime.engine.tick();
 assert.deepEqual(f.sent,[first.eventId,second.eventId,second.eventId]);
 assert.equal(f.disk().subscriptions[0].pending.length,0);
});

test('a prune-only rename error can retry without losing a surviving ACK',t=>{
 const h=setup(t),receipts=new DeliveredEvents(h.store,{now:h.now}),time=new Date(h.now()).toISOString();
 const ack={eventId:'first',subscriptionId:'synthetic-sub',generation:'synthetic-generation',source:'synthetic',scope:'alpha',recordId:'123',version:'b'.repeat(64),changeType:'created',observedAt:time,confirmedAt:time,proof:'callback_acknowledged'};
 receipts.retain(ack);receipts.retain({...ack,eventId:'second'});
 const keep=r=>r.eventId==='first',rename=fs.renameSync;
 fs.renameSync=(a,b)=>{rename(a,b);if(b===receipts.path)throw Error('synthetic prune EIO');};
 syncBuiltinESMExports();
 try{assert.throws(()=>receipts.prune(keep),/synthetic prune EIO/);}
 finally{fs.renameSync=rename;syncBuiltinESMExports();}
 receipts.prune(keep);
 assert.deepEqual(receipts.entries,[ack]);
 assert.deepEqual(new DeliveredEvents(h.store,{now:h.now}).entries,[ack]);
});
