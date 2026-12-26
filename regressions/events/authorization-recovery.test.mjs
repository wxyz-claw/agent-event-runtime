import test from 'node:test';
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {setup,record,deferred} from './helpers.mjs';
import {EventError} from '../../src/events-mcp/webhook.mjs';
import {failureFingerprint} from '../../src/events-mcp/source-retry.mjs';

async function fixture(t){
 const h=setup(t);
 h.rows([record('old','baseline')]);await h.engine.subscribe(h.params());await h.engine.tick();
 const sub=()=>h.store.state.subscriptions[0],before=structuredClone(sub());
 const calls={auth:0,wait:0,snapshot:0},snapshot=h.source.snapshot;
 h.source.authorize=async()=>{if(++calls.auth===1)throw new EventError(-32015,'reader_unavailable');};
 h.source.snapshot=async(...args)=>{calls.snapshot++;return snapshot(...args);};
 h.source.beginAuthorizationRecovery=()=>async({diagnostic,signal})=>{
  calls.wait++;assert.equal(diagnostic.reason,'reader_unavailable');assert.equal(signal.aborted,false);
  assert.equal(sub().failures,1);assert.equal(sub().lastSuccessfulScanAt,before.lastSuccessfulScanAt);
  assert.equal(h.engine.status().sources[0].paused,true);
  h.advance(1400);return true;
 };
 h.rows([record('old','baseline'),record('new','incoming')]);h.advance(60000);
 return {h,sub,before,calls};
}

test('a new session prompts one normal authorization and same-sweep delivery',async t=>{
 const {h,sub,calls}=await fixture(t);
 await Promise.all([h.engine.tick(),h.engine.tick()]);
 assert.deepEqual(calls,{auth:2,wait:1,snapshot:1});
 assert.equal(sub().failures,0);assert.equal(sub().lastFailure.reason,'reader_unavailable');
 assert.equal(sub().lastSuccessfulScanAt,new Date(h.now()).toISOString());
 assert.equal(h.deliveries.length,1);await h.engine.tick();assert.equal(h.deliveries.length,1);
});

test('a missing or failed observation preserves backoff and the old checkpoint',async t=>{
 for(const wait of [async()=>false,async()=>{throw Error('fixture unavailable');},async()=>({ready:true})]){
  const {h,sub,calls,before}=await fixture(t);h.source.beginAuthorizationRecovery=()=>wait;
  await h.engine.tick();
  assert.equal(calls.auth,1);assert.equal(calls.snapshot,0);assert.equal(sub().failures,1);
  assert.equal(sub().readRetryAt,h.now()+60000);assert.deepEqual(sub().checkpoint,before.checkpoint);
 }
});
test('a second rejection persists and never loops or unlocks a snapshot',async t=>{
 const {h,sub,calls}=await fixture(t);h.source.authorize=async()=>{calls.auth++;throw new EventError(-32015,'reader_unavailable');};
 await h.engine.tick();assert.deepEqual(calls,{auth:2,wait:1,snapshot:0});assert.equal(sub().failures,2);
 assert.equal(h.deliveries.length,0);assert.equal(sub().readRetryAt,h.now()+120000);
});
test('a denial never waits, a quiesce or changed generation never retries',async t=>{
 for(const kind of ['denial','quiesce','generation','expiry','pause']){
  const {h,sub,calls}=await fixture(t);
  if(kind==='denial')h.source.authorize=async()=>{calls.auth++;throw new EventError(-32012,'access_denied');};
  h.source.beginAuthorizationRecovery=()=>async()=>{
   calls.wait++;
   if(kind==='quiesce')h.engine.quiesceScans();
   if(kind==='generation')sub().generation=randomUUID();
   if(kind==='expiry')h.advance(7200001);
   if(kind==='pause')h.engine.pause();
   return true;
  };
  if(kind==='pause'||kind==='expiry')await assert.rejects(h.engine.tick());else await h.engine.tick();
  assert.equal(calls.auth,1);assert.equal(calls.wait,kind==='denial'?0:1);assert.equal(calls.snapshot,0);
 }
});
test('fresh authorization followed by a failed snapshot cannot claim recovery',async t=>{
 const {h,sub,before}=await fixture(t);
 h.source.snapshot=async()=>{throw new EventError(-32015,'reader_unavailable');};
 await h.engine.tick();assert.equal(sub().lastFailure.stage,'snapshot');assert.equal(sub().failures,2);
 assert.equal(sub().lastSuccessfulScanAt,before.lastSuccessfulScanAt);assert.deepEqual(sub().checkpoint,before.checkpoint);
});

test('a second access decision during the wait supersedes the hint',async t=>{
 const {h,sub,calls}=await fixture(t),waiting=deferred(),finish=deferred();
 h.source.beginAuthorizationRecovery=()=>async()=>{calls.wait++;waiting.resolve();return finish.promise;};
 const first=h.engine.tick();
 await waiting.promise;
 const overlap=h.engine.tick();
 assert.equal(sub().failures,1);
 h.source.authorize=async()=>{calls.auth++;throw new EventError(-32012,'access_denied');};
 await assert.rejects(h.engine.authorize(h.source,'alpha'),e=>e.data.reason==='access_denied');
 finish.resolve(true);await Promise.all([first,overlap]);
 assert.deepEqual(calls,{auth:2,wait:1,snapshot:0});assert.equal(sub().blocked,true);
 assert.equal(h.deliveries.length,0);
});

test('restart keeps the first failure and deadline without replaying the observer',async t=>{
 const {h,sub,calls,before}=await fixture(t);
 h.source.beginAuthorizationRecovery=()=>async()=>{calls.wait++;return false;};
 await h.engine.tick();
 const failure=structuredClone(sub().lastFailure),deadline=sub().readRetryAt;
 h.restart();await h.engine.tick();
 assert.deepEqual(sub().lastFailure,failure);assert.equal(sub().readRetryAt,deadline);
 assert.deepEqual(sub().checkpoint,before.checkpoint);assert.equal(calls.auth,1);
 h.advance(60000);await h.engine.tick();
 assert.deepEqual(calls,{auth:2,wait:1,snapshot:1});assert.equal(h.deliveries.length,1);
});

test('an operator retry consumes exactly one attempt and cannot start the automatic observer',async t=>{
 const {h,calls,sub}=await fixture(t);
 h.source.beginAuthorizationRecovery=()=>async()=>{calls.wait++;return false;};
 await h.engine.tick();
 h.source.authorize=async()=>{calls.auth++;throw new EventError(-32015,'reader_unavailable');};
 const {source,scope}=sub(),request={source,scope,expires_at:h.now()+10000,operation_id:'retry_'+'b'.repeat(32),
  failure_fingerprint:failureFingerprint(h.store.state,source,scope)};
 let intents=0;
 const response=await h.engine.retrySource(request,()=>intents++);
 assert.equal(intents,1);assert.equal(response.outcome,'failed');
 assert.deepEqual(calls,{auth:2,wait:1,snapshot:0});assert.equal(sub().failures,2);
});

test('quiescing stops an in-flight recovery wait or early authorization without adding a failure',async t=>{
 for(const phase of ['observer','recheck']){
  const {h,sub,calls,before}=await fixture(t),started=deferred(),release=deferred();
  let signal;
  const hold=s=>{signal=s;started.resolve();return release.promise;};
  h.source.beginAuthorizationRecovery=()=>async context=>{
   calls.wait++;
   return phase==='observer'?hold(context.signal):true;
  };
  h.source.authorize=async(_scope,context)=>{
   if(++calls.auth===1)throw new EventError(-32015,'reader_unavailable');
   return hold(context.signal);
  };
  const tick=h.engine.tick();await started.promise;
  const first=structuredClone(sub().lastFailure),deadline=sub().readRetryAt;
  h.engine.quiesceScans();
  const cancelled=signal.aborted;
  release.resolve(true);await tick;
  assert.equal(cancelled,true,phase);assert.equal(calls.auth,phase==='observer'?1:2);
  assert.equal(calls.snapshot,0);assert.equal(sub().failures,1);
  assert.deepEqual(sub().lastFailure,first);assert.equal(sub().readRetryAt,deadline);
  assert.deepEqual(sub().checkpoint,before.checkpoint);
 }
});
