import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,record,deferred} from './helpers.mjs';
import {EventError} from '../../src/events-mcp/webhook.mjs';
import {watchReadRetries} from '../../src/events-mcp/source-scheduling.mjs';
import {syntheticSource} from './helpers.mjs';

async function fixture(t,{blocked=false,snapshotFailure=false}={}){
  t.mock.timers.enable({apis:['setTimeout']});
  let rows=[record('initial','a')];
  const source={...syntheticSource({startedAt:0,observe:()=>structuredClone(rows)}),scopes:['alpha'],retryAtDeadline:true};
  const h=setup(t,{sources:[source]}),engine=h.engine,sub=()=>h.store.state.subscriptions[0];
  h.source=source;
  let checks=0,published=0;
  await engine.subscribe(h.params());await engine.tick();
  watchReadRetries(engine,{blocked:new Set(blocked?[h.source.id]:[]),publish:()=>{published++;}});
  const method=snapshotFailure?'snapshot':'authorize',original=h.source[method];
  h.source[method]=async(...args)=>{
    if(++checks===1)throw new EventError(-32015,'reader_deadline_exceeded');
    return original(...args);
  };
  const advance=ms=>{h.advance(ms);t.mock.timers.tick(ms);};
  advance(60000);await engine.tick();
  assert.equal(sub().failures,1);assert.equal(sub().readRetryAt,h.now()+60000);
  rows=[record('initial','a'),record('pending','b')];
  return {h,engine,sub,advance,checks:()=>checks,published:()=>published};
}
test('an eligible retry uses the existing delivery budget and source job',async t=>{
  const {h,engine,sub,advance,checks,published}=await fixture(t);
  engine.deliveryBudget.remaining=0;
  advance(59999);assert.equal(checks(),1);
  advance(1);
  const job=engine.sourceJobs.get(h.source.id);
  assert.ok(job,'the stored retry deadline must wake an idle source');
  await job;await Promise.resolve();
  assert.equal(checks(),2);assert.equal(sub().failures,0);
  assert.equal(sub().pending.length,1);assert.equal(h.deliveries.length,0);
  assert.equal(published(),1);
  await engine.tick();assert.equal(h.deliveries.length,1);
});
test('a second failure arms the longer backoff without a second attempt on the same wake',async t=>{
  const {engine,sub,h,advance}=await fixture(t);
  let calls=0;
  h.source.authorize=async()=>{if(++calls===1)throw new EventError(-32015,'reader_deadline_exceeded');};
  advance(60000);await engine.sourceJobs.get(h.source.id);
  assert.equal(calls,1);assert.equal(sub().failures,2);assert.equal(sub().readRetryAt,h.now()+120000);
  advance(60000);await engine.tick();
  advance(59999);assert.equal(calls,1);
  advance(1);await engine.sourceJobs.get(h.source.id);
  assert.equal(calls,2);assert.equal(sub().failures,0);assert.equal(h.deliveries.length,1);
});
test('a new callback shares one retry snapshot and establishes a baseline without replay',async t=>{
  const {engine,h,advance,checks}=await fixture(t,{snapshotFailure:true});
  const added=await engine.subscribe(h.params('changed'));
  advance(60000);await engine.sourceJobs.get(h.source.id);
  assert.equal(checks(),2);
  const baseline=h.store.state.subscriptions.find(s=>s.id===added.id);
  assert.equal(baseline.baselinePending,false);assert.equal(baseline.sequence,0);
  assert.equal(Object.keys(baseline.records).length,2);
  assert.equal(h.deliveries.length,1);assert.equal(h.deliveries[0].event.data.record_id,'pending');
});
for(const reason of ['pin','recovered','expired','blocked','removed','replacement','fault','paused','quiesced','enrollment']){
    test('an obsolete retry cannot start a scan after '+reason,async t=>{
      const {h,engine,sub,checks,advance}=await fixture(t,{blocked:reason==='pin'});
      if(reason==='recovered'){sub().failures=0;delete sub().readRetryAt;}
      if(reason==='expired')sub().expires=h.now()+59000;
      if(reason==='blocked')sub().blocked=true;
      if(reason==='removed')h.store.state.subscriptions=[];
      if(reason==='replacement')sub().generation='fabricated-other-generation';
      if(reason==='fault')engine.storageFault=true;
      if(reason==='paused')engine.pause();
      if(reason==='quiesced')engine.quiesceScans();
      if(reason==='enrollment'){engine.enrollmentQuietMs=5000;engine.pendingEnrollments=1;}
      advance(60000);await Promise.resolve();
      assert.equal(engine.sourceJobs.size,0);assert.equal(checks(),1);assert.equal(h.deliveries.length,0);
    });
}
test('simultaneous ordinary and deadline wakes share one authorization and commit',async t=>{
  const {engine,sub,h,advance}=await fixture(t);
  const gate=deferred(),entered=deferred();let calls=0;
  h.source.authorize=async()=>{calls++;entered.resolve();await gate.promise;};
  advance(60000);const job=engine.sourceJobs.get(h.source.id);
  assert.ok(job);
  const ordinary=engine.tick();
  await entered.promise;
  assert.equal(engine.sourceJobs.get(h.source.id),job);
  gate.resolve();await Promise.all([ordinary,job]);
  assert.equal(calls,1);assert.equal(sub().failures,0);assert.equal(h.deliveries.length,1);
});
