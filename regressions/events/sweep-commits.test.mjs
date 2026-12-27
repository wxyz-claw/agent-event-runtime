// Fabricated sources, owner-only temporary stores and in-process callbacks.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import {syncBuiltinESMExports} from 'node:module';
import {syntheticSource} from './helpers.mjs';
import {setup, record, SECRET2} from './helpers.mjs';

const fault = {data:{reason:'storage_uncertain_restart_required'}};
const disk = h => JSON.parse(fs.readFileSync(h.store.path, 'utf8'));
function fixture(t, count=3) {
  let rows=[];
  const sources=Array.from({length:count},(_,i)=>({
    ...syntheticSource({startedAt:0,observe:()=>rows}),
    id:i===0?'synthetic':'fixture-'+i, pollMs:900000
  }));
  const h=setup(t,{sources});
  return Object.assign(h,{sources, change(){rows=[record('fixture-a',1)];}});
}
function intercept(t, name, check) {
  const original=fs[name];
  fs[name]=(...args)=>{check(...args);return original(...args);};
  syncBuiltinESMExports();
  t.after(()=>{fs[name]=original;syncBuiltinESMExports();});
}
function countCommits(h,after) {
  const save=h.store.save.bind(h.store);
  let count=0;
  h.store.save=()=>{save();count++;after?.(count);};
  return ()=>count;
}

test('one real commit per idle tick, including after a concurrent tick and restart', async t=>{
  const h=fixture(t,5);
  const count=countCommits(h);
  await Promise.all([h.engine.tick(),h.engine.tick()]);
  assert.equal(count(),1);
  await h.engine.tick();
  assert.equal(count(),2);
  h.restart();
  const after=countCommits(h);
  await h.engine.tick();
  assert.equal(after(),1);
});

test('a shared prune never skips a due authorization or checkpoint',async t=>{
  const h=fixture(t);
  for(const source of h.sources)await h.engine.subscribe({...h.params(),name:source.id+'.record.created'});
  const count=countCommits(h);
  await h.engine.tick();
  assert.equal(count(),1+2*h.sources.length);
  assert.ok(disk(h).subscriptions.every(s=>!s.baselinePending && s.nextPoll===h.now()+900000));
  await h.engine.tick();
  assert.equal(count(),2+2*h.sources.length);
});

test('a later prune in one tick commits rotation and subscription expiry',async t=>{
  const h=fixture(t);
  await h.engine.subscribe({...h.params(),ttlMs:360000});
  await h.engine.tick();
  await h.engine.subscribe({...h.params('created','alpha',SECRET2),ttlMs:360000});
  const count=countCommits(h,n=>{
    if(n===1)h.advance(300000);
    if(n===2){assert.ok(!disk(h).subscriptions[0].previousSecret);h.advance(60000);}
  });
  await h.engine.tick();
  assert.equal(count(),3);
  assert.equal(disk(h).subscriptions.length,0);
  h.restart();
  assert.equal(h.store.state.subscriptions.length,0);
});

test('losing writer ownership mid-sweep latches a fault before source work',async t=>{
  const h=fixture(t);
  await h.engine.subscribe(h.params());
  let reads=0;
  h.sources[0].authorize=async()=>{reads++;};
  countCommits(h,n=>{if(n===1)fs.unlinkSync(h.store.lock);});
  await assert.rejects(h.engine.tick(),fault);
  assert.ok(h.engine.sessionController.signal.aborted);
  await assert.rejects(h.engine.tick(),fault);
  assert.equal(reads,0);
});

for(const drain of [false,true])for(const failAt of [1,2])test(`disk full on write ${failAt} blocks pending retry, quiesced=${drain}`,async t=>{
  const h=fixture(t);
  await h.engine.subscribe(h.params());
  await h.engine.tick();
  h.engine.post=async()=>({status:503,ok:false,body:'{}'});
  h.change();h.advance(900000);
  await h.engine.tick();
  const [pending]=disk(h).subscriptions[0].pending;
  assert.equal(pending.attempts,1);
  h.advance(60000);
  if(drain)h.engine.quiesceScans();
  let attempts=0;
  h.engine.post=async()=>{attempts++;return{status:200,ok:true,body:'{}'};};
  let writes=0;
  intercept(t,'openSync',(file,flags)=>{
    if(flags==='wx' && file.startsWith(h.store.path+'.') && ++writes===failAt)
      throw Object.assign(Error('synthetic disk full'),{code:'ENOSPC'});
  });
  await assert.rejects(h.engine.tick(),fault);
  assert.equal(writes,failAt);
  assert.equal(attempts,0);
  assert.deepEqual(disk(h).subscriptions[0].pending,[pending]);
  h.restart();
  await h.engine.tick();
  assert.deepEqual(h.deliveries.map(d=>d.event.eventId),[pending.event.eventId]);
  assert.equal(disk(h).subscriptions[0].pending.length,0);
});

for(const directory of [false,true])test('initial fsync failure fences all jobs, directory='+directory,async t=>{
  const h=fixture(t);
  await h.engine.subscribe(h.params());
  let failed=false,reads=0;
  h.sources[0].authorize=async()=>{reads++;};
  intercept(t,'fsyncSync',fd=>{
    if(!failed && fs.fstatSync(fd).isDirectory()===directory){failed=true;throw Error('synthetic fsync failure');}
  });
  await assert.rejects(h.engine.tick(),fault);
  assert.equal(reads,0);
  assert.ok(h.engine.storageFault);
  h.restart();
  await h.engine.tick();
  assert.equal(reads,1);
});

test('a writer losing its lease during temp fsync cannot publish new state',async t=>{
  const h=fixture(t,1),before=disk(h);
  let lost=false;
  intercept(t,'fsyncSync',fd=>{
    if(!lost && fs.fstatSync(fd).isFile()){lost=true;fs.unlinkSync(h.store.lock);}
  });
  await assert.rejects(h.engine.exclusive(()=>{h.store.state.session.ended=true;h.engine.persist();}),fault);
  assert.ok(lost);
  assert.deepEqual(disk(h),before);
  h.restart();assert.deepEqual(disk(h),before);
});

test('idle sweeps skip empty scope copies and still read a peer enrolled during the sweep',async t=>{
  const observed=[];
  const source={...syntheticSource({startedAt:0,observe:async scope=>{
    observed.push(scope);
    if(scope==='alpha')await h.engine.subscribe(h.params('created','beta'));
    return [];
  }}),scopes:['alpha','beta','unused1','unused2','unused3']};
  const h=setup(t,{sources:[source]});
  await h.engine.subscribe(h.params());
  await h.engine.tick();
  assert.deepEqual(observed,['alpha','beta']);
  const original=globalThis.structuredClone;
  let copies=0;
  globalThis.structuredClone=(value,...args)=>{
    if(value===h.store.state)copies++;
    return original(value,...args);
  };
  try{await h.engine.tick();}finally{globalThis.structuredClone=original;}
  assert.ok(copies<=3,'only the prune and two occupied scopes need rollback snapshots');
  assert.deepEqual(observed,['alpha','beta']);
  const state=disk(h);
  await assert.rejects(h.engine.exclusive(()=>{h.store.state.subscriptions=[];throw Error('rollback');}),/rollback/);
  assert.deepEqual(h.store.state,state);
});

test('a session expiring after prune is fenced even when no scope has subscriptions',async t=>{
  const h=setup(t,{sessionMs:5000});
  countCommits(h,n=>{if(n===1)h.advance(5000);});
  await assert.rejects(h.engine.tick(),{data:{reason:'session_ended'}});
  assert.equal(disk(h).session.ended,true);
});
