// The private rename log has just two outcomes. The unique temp proves
// rename never consumed it. A return to old bytes alone proves nothing.
import {syncBuiltinESMExports} from 'node:module';
import {DeliveredEvents} from './recovery-fixture.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import fs,{mkdtempSync,readFileSync,rmSync,writeFileSync,unlinkSync} from 'node:fs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {deliveryPair,openContinuity,sealDelivery} from '../../src/events-mcp/delivery-continuity.mjs';
import {EventStore} from '../../src/events-mcp/store.mjs';

function fixture(t){
 const dir=mkdtempSync(join(tmpdir(),'events-continuity-'));
 t.after(()=>rmSync(dir,{force:true,recursive:true}));
 const put=(name,bytes)=>writeFileSync(join(dir,name),bytes,{mode:0o600});
 const read=name=>readFileSync(join(dir,name),'utf8');
 const initial='{"schema":1,"subscriptions":[]}';
 put('state.json',initial);
 const prior=deliveryPair(dir);
 sealDelivery(dir,prior);
 return{dir,put,read,prior,initial};
}
const log='delivery-continuity.json',catalog='delivered-events.json';

test('an interrupted first enrollment resumes only with exactly the approved outbox and catalog',t=>{
 const {dir,put,read,prior,initial}=fixture(t);
 const epoch=openContinuity(dir).epoch;
 // Reproduce the point after the new digest was published, before state.
 put('state.json',initial);
 assert.throws(()=>new EventStore(dir),/continuity/);
 sealDelivery(dir,prior);
 assert.equal(JSON.parse(read('state.json')).deliveryEpoch,epoch);
 sealDelivery(dir,prior);
 put(catalog,'{"entries":[]}');
 assert.throws(()=>sealDelivery(dir,prior),/continuity/);
});

test('unconsumed intent needs exact temp, previous hash and unaffected sibling before recovery',t=>{
 const {dir,put,read}=fixture(t);
 const record=JSON.parse(read(log)),temp=catalog+'.interrupted.tmp',next='{"entries":[{"id":"fabricated"}]}';
 record.write={name:catalog,temp,previous:null};
 record.pair[catalog]=createHash('sha256').update(next).digest('hex');
 put(log,JSON.stringify(record));
 assert.throws(()=>openContinuity(dir),/continuity/);
 put(temp,'wrong bytes');
 assert.throws(()=>openContinuity(dir),/continuity/);
 put(temp,next);
 const state=read('state.json');
 put('state.json',state+' ');
 assert.throws(()=>openContinuity(dir),/continuity/);
 assert.equal(read(log),JSON.stringify(record));
 put('state.json',state);
 assert.equal(openContinuity(dir).epoch,record.epoch);
 assert.equal(JSON.parse(read(log)).pair[catalog],null);
});

test('consumed ACK temp cannot authorize a later loss of proof, even when the previous catalog was absent',t=>{
 const {dir,put}=fixture(t);
 const temp=catalog+'.publication.tmp',next='{"entries":[{"id":"fabricated"}]}';
 put(temp,next);
 openContinuity(dir).publish(join(dir,catalog),join(dir,temp),next);
 assert.ok(openContinuity(dir));
 unlinkSync(join(dir,catalog));
 assert.throws(()=>new EventStore(dir),/continuity/);
});

for(const target of ['state.json',catalog])for(const rollbackFails of [true,false]){
 test(target+' rename EIO: '+(rollbackFails?'ENOSPC withdrawing intent preserves restart proof':'durable withdrawal permits retry and cleanup'),t=>{
  const {dir,read}=fixture(t),before=deliveryPair(dir);
  const store=new EventStore(dir),receipts=new DeliveredEvents(store,{now:()=>0});
  t.after(()=>store.close());
  // Valid state with different bytes, or a first synthetic ACK.
  store.state={subscriptions:[],schema:1};
  const at=new Date(0).toISOString(),ack={eventId:'fixture',subscriptionId:'synthetic-sub',generation:'synthetic-generation',
   source:'synthetic',scope:'fixture-scope',recordId:'fixture-record',version:'a'.repeat(64),
   changeType:'created',observedAt:at,confirmedAt:at,proof:'callback_acknowledged'};
  const commit=target===catalog?()=>receipts.retain(ack):()=>store.save();
  const rename=fs.renameSync;
  let temp,withdrawals=0;
  fs.renameSync=(from,to)=>{
   if(to===join(dir,target)){temp=from;throw Object.assign(Error('synthetic publication'),{code:'EIO'});}
   if(temp&&to===join(dir,log)){
    withdrawals++;
    if(rollbackFails)throw Object.assign(Error('synthetic withdrawal'),{code:'ENOSPC'});
   }
   return rename(from,to);
  };
  syncBuiltinESMExports();
  try{assert.throws(commit,{code:rollbackFails?'ENOSPC':'EIO'});}
  finally{fs.renameSync=rename;syncBuiltinESMExports();}
  assert.equal(withdrawals,1);
  assert.deepEqual(deliveryPair(dir),before);
  const record=JSON.parse(read(log));
  if(!rollbackFails){
   assert.equal(record.write,undefined);
   assert.equal(fs.existsSync(temp),false);
   commit();
   assert.notEqual(deliveryPair(dir)[target],before[target]);
   return;
  }
  assert.equal(join(dir,record.write.temp),temp);
  assert.equal(createHash('sha256').update(readFileSync(temp)).digest('hex'),record.pair[target]);
  assert.throws(()=>receipts.assertWritable(),{data:{reason:'storage_uncertain_restart_required'}});
  assert.throws(()=>store.save(),/continuity/);
  store.close();
  const reopened=new EventStore(dir);
  t.after(()=>reopened.close());
  assert.deepEqual(deliveryPair(dir),before);
  assert.equal(JSON.parse(read(log)).write,undefined);
  const fresh=new DeliveredEvents(reopened,{now:()=>0});
  assert.equal(fresh.find(ack.eventId),null);
  fresh.retain(ack);
  assert.deepEqual(fresh.find(ack.eventId),ack);
 });
}

for(const fault of ['full','sibling drift','checkpoint drift','withdrawal sync']){
 test('enrolled prune with checkpoint failure: '+fault,t=>{
  const {dir,put,read}=fixture(t),store=new EventStore(dir),receipts=new DeliveredEvents(store,{now:()=>0});
  t.after(()=>store.close());
  const at=new Date(0).toISOString(),ack={eventId:'fixture',subscriptionId:'synthetic-sub',generation:'synthetic-generation',
   source:'synthetic',scope:'fixture-scope',recordId:'fixture-record',version:'a'.repeat(64),
   changeType:'created',observedAt:at,confirmedAt:at,proof:'callback_acknowledged'};
  receipts.retain(ack);
  const previous=read(log),bytes=read(catalog),rename=fs.renameSync;
  let attempts=0;
  fs.renameSync=(from,to)=>{
   if(to!==join(dir,log))return rename(from,to);
   attempts++;
   if(fault==='withdrawal sync'){
    // Both renames did occur, but neither call confirmed directory durability.
    rename(from,to);
    throw Object.assign(Error('synthetic post-rename'),{code:'EIO'});
   }
   if(attempts===1&&fault==='sibling drift')put('state.json',read('state.json')+' ');
   if(attempts===1&&fault==='checkpoint drift')put(log,previous+' ');
   throw Object.assign(Error('synthetic full'),{code:'ENOSPC'});
  };
  syncBuiltinESMExports();
  try{assert.throws(()=>receipts.prune(()=>false));}
  finally{fs.renameSync=rename;syncBuiltinESMExports();}
  assert.equal(read(catalog),bytes);
  assert.deepEqual(receipts.find(ack.eventId),ack);
  if(fault==='full'){
   assert.equal(read(log),previous);
   receipts.assertWritable();
   assert.equal(attempts,1);
   assert.equal(fs.readdirSync(dir).some(name=>name.endsWith('.tmp')),false);
   receipts.prune(()=>false);
   assert.deepEqual(JSON.parse(read(catalog)).entries,[]);
  }else{
   assert.equal(attempts,fault==='withdrawal sync'?2:1);
   assert.throws(()=>receipts.assertWritable(),{data:{reason:'storage_uncertain_restart_required'}});
   assert.ok(fs.existsSync(store.continuity.pendingTemp));
  }
 });
}
