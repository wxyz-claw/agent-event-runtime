import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {setup,record} from './helpers.mjs';
import {EventError} from '../../src/events-mcp/webhook.mjs';
import {fixtureProfile} from './helpers.mjs';
const {scanFailure,validScanFailure,scanRetryDelay}=fixtureProfile.diagnostics;

test('scan failure category survives restart and renewal; verified retry records recovery without clearing the gap',async t=>{
 const h=setup(t);h.rows([record('old','v0')]);await h.engine.subscribe(h.params());await h.engine.tick();
 const before=structuredClone(h.store.state.subscriptions[0]),snapshot=h.source.snapshot;
 h.source.snapshot=async()=>{throw new EventError(-32015,'records_changed_during_scan');};
 h.advance(60000);await h.engine.tick();
 const failure={at:new Date(h.now()).toISOString(),stage:'snapshot',exception_type:'event_error',code:-32015,reason:'records_changed_during_scan'};
 assert.deepEqual(h.store.state.subscriptions[0].lastFailure,failure);
 assert.deepEqual(h.store.state.subscriptions[0].records,before.records);
 assert.deepEqual(h.engine.status().sources[0].diagnostics,{failed_scopes:1,latest_failure:failure,latest_recovery_at:null});
 h.restart();await h.engine.subscribe(h.params());assert.deepEqual(h.store.state.subscriptions[0].lastFailure,failure);
 h.source.snapshot=snapshot;h.advance(1800000);await h.engine.tick();
 assert.equal(h.store.state.subscriptions[0].failures,0);
 assert.equal(h.engine.status().sources[0].coverage,'gap_review_required');
 assert.deepEqual(h.engine.status().sources[0].diagnostics,{failed_scopes:0,latest_failure:failure,latest_recovery_at:new Date(h.now()).toISOString()});
});

test('authorization and checkpoint failures retain distinct safe stages',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();
 const authorize=h.source.authorize;
 h.source.authorize=async()=>{throw new EventError(-32012,'scope_forbidden');};
 await h.engine.list();assert.equal(h.store.state.subscriptions[0].lastFailure.stage,'authorization');
 assert.equal(h.store.state.subscriptions[0].lastFailure.reason,'scope_forbidden');
 assert.equal(h.store.state.subscriptions[0].blocked,true);
 h.source.authorize=authorize;
 const g=setup(t);await g.engine.subscribe(g.params());await g.engine.tick();
 const snapshot=g.source.snapshot;
 g.source.snapshot=async(...args)=>{const result=await snapshot(...args);result.bySubscription[g.store.state.subscriptions[0].id]=[{id:'invalid id',version:null}];return result;};
 g.advance(60000);await g.engine.tick();
 assert.equal(g.store.state.subscriptions[0].lastFailure.stage,'checkpoint');
 assert.equal(g.store.state.subscriptions[0].lastFailure.reason,'invalid_source_observation');
});

test('untrusted exception messages, names, codes, causes and getters never enter durable diagnostics or status',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();
 const marker='PRIVATE_DIAGNOSTIC_SENTINEL';const error=new EventError(-32015,marker);
 error.name=marker;error.cause={body:marker};error.stack=marker;
 Object.defineProperty(error,'code',{get(){throw new Error(marker);}});
 h.source.snapshot=async()=>{throw error;};h.advance(60000);await h.engine.tick();
 const d=h.store.state.subscriptions[0].lastFailure;
 assert.equal(d.exception_type,'event_error');assert.equal(d.code,null);assert.equal(d.reason,'unclassified');
 const saved=readFileSync(join(h.directory,'state.json'),'utf8'),status=JSON.stringify(h.engine.status());
 assert.ok(!saved.includes(marker));assert.ok(!status.includes(marker));
 for(const secret of ['receiver.example','old',h.params().delivery.secret])assert.ok(!status.includes(secret));
});

test('future saved label restarts safely and preserves saved and fresh retry scheduling',async t=>{
 const h=setup(t);h.rows([record('old','v0')]);await h.engine.subscribe(h.params());await h.engine.tick();
 h.source.snapshot=async()=>{throw new EventError(-32015,'reader_unavailable');};
 h.advance(60000);await h.engine.tick();
 const path=join(h.directory,'state.json'),saved=JSON.parse(readFileSync(path,'utf8'));
 const sub=saved.subscriptions[0],retryAt=sub.readRetryAt;
 // Fabricated future writer: the envelope is unchanged, only a new label exists.
 sub.lastFailure.reason='future_synthetic_transient_label';
 writeFileSync(path,JSON.stringify(saved));h.restart();
 const expected=structuredClone(sub);expected.lastFailure.reason='unclassified';
 assert.deepEqual(h.store.state.subscriptions[0],expected);
 assert.equal(h.engine.status().sources[0].diagnostics.latest_failure.reason,'unclassified');
 assert.ok(!readFileSync(path,'utf8').includes('future_synthetic_transient_label'));
 h.restart();assert.deepEqual(h.store.state.subscriptions[0],expected);
 let scans=0;h.source.snapshot=async()=>{scans++;throw new EventError(-32015,'reader_unavailable');};
 h.advance(retryAt-h.now()-1);await h.engine.tick();assert.equal(scans,0);
 h.advance(1);await h.engine.tick();assert.equal(scans,1);
 assert.equal(h.store.state.subscriptions[0].readRetryAt-h.now(),120000);
 assert.equal(h.deliveries.length,0); // No historical baseline replay.
});

test('compatible restart with a future label preserves queued delivery and checkpoint progress',async t=>{
 let deliver=false;const accepted=[];
 const h=setup(t,{post:async(_url,_headers,body)=>{
  const event=JSON.parse(body);if(event.type==='verification')return{status:200,ok:true,body};
  if(deliver)accepted.push(event.eventId);
  return{status:deliver?200:503,ok:deliver,body:'{}'};
 }});
 h.rows([record('old','v0')]);await h.engine.subscribe(h.params());await h.engine.tick();
 h.rows([record('old','v0'),record('new','v1')]);h.advance(60000);await h.engine.tick();
 const snapshot=h.source.snapshot;h.source.snapshot=async()=>{throw new EventError(-32015,'reader_unavailable');};
 h.advance(60000);await h.engine.tick();
 const path=join(h.directory,'state.json'),saved=JSON.parse(readFileSync(path,'utf8'));
 const before=saved.subscriptions[0];assert.equal(before.pending.length,1);
 before.lastFailure.reason='future_synthetic_label';writeFileSync(path,JSON.stringify(saved));h.restart();
 const expected=structuredClone(before);expected.lastFailure.reason='unclassified';
 assert.deepEqual(h.store.state.subscriptions[0],expected);
 h.source.snapshot=snapshot;deliver=true;h.advance(before.readRetryAt-h.now());await h.engine.tick();
 assert.deepEqual(accepted,[before.pending[0].event.eventId]);
 assert.equal(h.store.state.subscriptions[0].pending.length,0);
 assert.deepEqual(h.store.state.subscriptions[0].records,before.records);
 h.restart();h.advance(60000);await h.engine.tick();assert.equal(accepted.length,1);
});

test('malformed and private saved diagnostics cannot stop startup or escape into status/state',async t=>{
 for(const diagnostic of [null,[],{body:'PRIVATE_DIAGNOSTIC_SENTINEL'},
  {at:'PRIVATE_DIAGNOSTIC_SENTINEL',stage:'snapshot',exception_type:'error',code:null,reason:'unclassified'},
  {at:'2026-10-02T00:00:00.000Z',stage:'snapshot',exception_type:'error',code:null,reason:{body:'PRIVATE_DIAGNOSTIC_SENTINEL'}},
  {at:'2026-10-02T00:00:00.000Z',stage:'PRIVATE_DIAGNOSTIC_SENTINEL',exception_type:'error',code:null,reason:'unclassified'},
  {at:'2026-10-02T00:00:00.000Z',stage:'snapshot',exception_type:'error',code:'PRIVATE_DIAGNOSTIC_SENTINEL',reason:'unclassified'}]){
  const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();
  const path=join(h.directory,'state.json'),saved=JSON.parse(readFileSync(path,'utf8'));
  const sub=saved.subscriptions[0];sub.lastFailure=diagnostic;sub.lastRecoveredAt='PRIVATE_DIAGNOSTIC_SENTINEL';
  sub.lastSuccessfulScanAt='PRIVATE_DIAGNOSTIC_SENTINEL';sub.lastScanDurationMs='PRIVATE_DIAGNOSTIC_SENTINEL';
  sub.readRetryAt=h.now()+60000;sub.failures=1;
  const core=structuredClone(sub);for(const key of ['lastFailure','lastRecoveredAt','lastSuccessfulScanAt','lastScanDurationMs'])delete core[key];
  writeFileSync(path,JSON.stringify(saved));h.restart();
  const actual=structuredClone(h.store.state.subscriptions[0]);for(const key of ['lastFailure','lastRecoveredAt','lastSuccessfulScanAt','lastScanDurationMs'])delete actual[key];
  assert.deepEqual(actual,core);
  assert.ok(!JSON.stringify(h.engine.status()).includes('PRIVATE_DIAGNOSTIC_SENTINEL'));
  assert.ok(!readFileSync(path,'utf8').includes('PRIVATE_DIAGNOSTIC_SENTINEL'));
 }
});

test('diagnostic normalization does not relax subscription, checkpoint or outbox validation',async t=>{
 for(const corrupt of [sub=>{sub.owner='other-owner';},sub=>{sub.checkpoint.contract='other_contract';},sub=>{sub.pending=[{event:{body:'PRIVATE_DIAGNOSTIC_SENTINEL'}}];}]){
  const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();
  const path=join(h.directory,'state.json'),saved=JSON.parse(readFileSync(path,'utf8'));
  saved.subscriptions[0].lastFailure={body:'PRIVATE_DIAGNOSTIC_SENTINEL'};corrupt(saved.subscriptions[0]);
  writeFileSync(path,JSON.stringify(saved));assert.throws(()=>h.restart(),/invalid_saved_(state|checkpoint|outbox)/);
 }
});

test('source-declared coverage classifications survive without copying arbitrary strings',()=>{
 for(const reason of ['records_changed_during_scan','checkpoint_anchor_missing','continuity_unverified','pagination_metadata_required']){
  assert.equal(scanFailure(new EventError(-32015,reason),'snapshot',Date.UTC(2026,9,2)).reason,reason);
 }
});

test('source failed-scope count deduplicates supported event subscriptions for the same scope',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());await h.engine.subscribe(h.params('modified'));await h.engine.tick();
 h.source.snapshot=async()=>{throw new EventError(-32015,'continuity_unverified');};
 h.advance(60000);await h.engine.tick();
 assert.equal(h.store.state.subscriptions.filter(s=>s.failures>0).length,2);
 assert.equal(h.engine.status().sources[0].diagnostics.failed_scopes,1);
});

test('invalid calendar dates and noncanonical timestamps fail saved-diagnostic validation',()=>{
 const valid=scanFailure(new Error('synthetic'),'snapshot',Date.UTC(2026,9,2));
 for(const at of ['2026-02-30T12:00:00.000Z','2026-10-02T24:00:00.000Z','2026-10-02T00:00:00Z'])assert.equal(validScanFailure({...valid,at}),false);
});

test('throwing prototype traps retain failure and backoff for snapshot and authorization',async t=>{
 for(const stage of ['snapshot','authorization']){
  const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();
  const error=new Proxy({}, {getPrototypeOf(){throw new Error('PRIVATE_PROXY_SENTINEL');}});
  if(stage==='snapshot')h.source.snapshot=async()=>{throw error;};else h.source.authorize=async()=>{throw error;};
  h.advance(60000);await h.engine.tick();
  const sub=h.store.state.subscriptions[0];
  assert.equal(sub.failures,1);assert.equal(sub.readRetryAt-h.now(),1800000);
  assert.equal(sub.lastFailure.stage,stage);assert.equal(sub.lastFailure.exception_type,'unknown');
  assert.equal(h.engine.status().sources[0].coverage,'gap_review_required');
 }
});


test('local reader cancellation retains its existing non-transient retry policy',()=>{
 assert.equal(scanRetryDelay({reason:'reader_cancelled'},1),1800000);
 for(const count of [2,3,4,5,19])assert.equal(scanRetryDelay({reason:'reader_cancelled'},count),3600000);
});
