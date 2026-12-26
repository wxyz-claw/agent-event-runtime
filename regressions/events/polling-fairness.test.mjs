import test from 'node:test';
import assert from 'node:assert/strict';
import {setImmediate as turn} from 'node:timers/promises';
import {setup,SECRET,deferred} from './helpers.mjs';
import {failureLane} from '../../src/events-mcp/catalog.mjs';
import {EventError} from '../../src/events-mcp/webhook.mjs';

const params=(source,scope='alpha')=>({name:`${source}.record.changed`,arguments:{scope_id:scope},delivery:{mode:'webhook',url:`https://receiver.example.test/${source}/${scope}`,secret:SECRET}});
function fixture(id,{snapshot=async()=>{},authorize=async()=>{}}={}){
 return{id,recordType:'record',failures:[failureLane(['reader_unavailable'],['reader_unavailable'])],scopeKey:'scope_id',scopes:['alpha'],pollMs:60000,contract:'fixture_contract',authorize,
  async snapshot(scope,{subscriptions,...context}){await snapshot(scope,context);return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,[]])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'fixture_contract'}]))};}};
}

test('a held source does not prevent another source from scanning again when due',async t=>{
 const entered=deferred(),release=deferred();let healthyScans=0;
 const slow=fixture('slow',{snapshot:async()=>{entered.resolve();await release.promise;}});
 const healthy=fixture('healthy',{snapshot:async()=>{healthyScans++;}});
 const h=setup(t,{sources:[slow,healthy]});
 await h.engine.subscribe(params('slow'));await h.engine.subscribe(params('healthy'));
 const first=h.engine.tick();await entered.promise;await turn();
 try{
  assert.equal(healthyScans,1,'an independent site must not wait for a held source');
  h.advance(60000);const second=h.engine.tick();await turn();
  assert.equal(healthyScans,2,'later timer wakes must scan the healthy site while the slow site is still held');
  release.resolve();await Promise.all([first,second]);
 }finally{release.resolve();await first;}
});

test('same-filter lease renewal cannot globally suppress due observations',async t=>{
 const entered=deferred(),release=deferred();let hold=false,scans=0;
 const source=fixture('fixture',{snapshot:async()=>{scans++;}});
 const h=setup(t,{sources:[source],enrollmentQuietMs:5000,post:async(_u,_h,body)=>{if(hold){entered.resolve();await release.promise;}return{ok:true,status:200,body};}});
 await h.engine.subscribe(params('fixture'));h.advance(5000);await h.engine.tick();
 const generation=h.store.state.subscriptions[0].generation;
 h.advance(60000);hold=true;const renewal=h.engine.subscribe(params('fixture'));await entered.promise;
 const poll=h.engine.tick();await turn();hold=false;release.resolve();await Promise.all([renewal,poll]);
 assert.equal(scans,2,'renewing the same lifetime must not be treated as a fresh enrollment burst');
 assert.equal(h.store.state.subscriptions[0].generation,generation);
});

test('a classified transient reader outage retries promptly without dropping its baseline or gap warning',async t=>{
 let fail=false;
 const source=fixture('fixture',{snapshot:async()=>{if(fail)throw new EventError(-32015,'reader_unavailable');}});
 const h=setup(t,{sources:[source]});await h.engine.subscribe(params('fixture'));await h.engine.tick();
 const before=structuredClone(h.store.state.subscriptions[0]);h.advance(60000);fail=true;await h.engine.tick();
 let sub=h.store.state.subscriptions[0];assert.equal(sub.readRetryAt-h.now(),60000,'transient source errors should not create a thirty-minute observation gap');
 assert.equal(sub.generation,before.generation);assert.deepEqual(sub.checkpoint,before.checkpoint);assert.deepEqual(sub.records,before.records);
 h.advance(60000);fail=false;await h.engine.tick();sub=h.store.state.subscriptions[0];
 assert.equal(sub.failures,0);assert.equal(sub.warning,'interrupted_scan_review_required');assert.equal(sub.baselinePending,false);
});

test('concurrent source workers share the existing twenty-delivery budget',async t=>{
 let publish=false;
 const sources=['first','second'].map(id=>({...fixture(id),async snapshot(_scope,{subscriptions}){
  return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,publish?Array.from({length:15},(_,i)=>({id:`fixture-${i}`,version:'a'.repeat(64)})):[]])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'fixture_contract'}]))};
 }}));
 const h=setup(t,{sources});for(const source of sources)await h.engine.subscribe(params(source.id));await h.engine.tick();
 publish=true;h.advance(60000);await h.engine.tick();assert.equal(h.deliveries.length,20);
 assert.equal(h.store.state.subscriptions.reduce((n,s)=>n+s.pending.length,0),10);
 await h.engine.tick();assert.equal(h.deliveries.length,30);
});

test('freshness is measured only after a successful scan and survives same-generation renewal and restart',async t=>{
 const source=fixture('fixture',{snapshot:async()=>{h.advance(25000);}});
 const h=setup(t,{sources:[source]});await h.engine.subscribe(params('fixture'));
 assert.equal(h.engine.status().sources[0].scan_freshness.measured_scopes,0);await h.engine.tick();
 const stamp=h.store.state.subscriptions[0].lastSuccessfulScanAt;
 await h.engine.subscribe(params('fixture'));h.restart();h.advance(12000);
 assert.equal(h.store.state.subscriptions[0].lastSuccessfulScanAt,stamp);
 assert.deepEqual(h.engine.status().sources[0].scan_freshness,{measured_scopes:1,earliest_success_at:stamp,newest_success_at:stamp,max_age_seconds:12,min_age_seconds:12,latest_scan_duration_ms:25000});
});

test('overlapping workers do not starve a healthy source after the delivery budget is exhausted',async t=>{
 const entered=deferred(),release=deferred();let hold=false,publish=false;
 const slow=fixture('slow',{snapshot:async()=>{if(hold){entered.resolve();await release.promise;}}});
 const healthy={...fixture('healthy'),async snapshot(_scope,{subscriptions}){return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,publish?Array.from({length:25},(_,i)=>({id:`fixture-${i}`,version:'b'.repeat(64)})):[]])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'fixture_contract'}]))};}};
 const h=setup(t,{sources:[slow,healthy]});await h.engine.subscribe(params('slow'));await h.engine.subscribe(params('healthy'));await h.engine.tick();
 hold=true;publish=true;h.advance(60000);const first=h.engine.tick();await entered.promise;
 // Wait for the healthy worker to finish; the held worker is deliberately unresolved.
 while(h.engine.sourceJobs.has('healthy'))await turn();
 try{
  assert.equal(h.deliveries.length,20);h.advance(60000);const next=h.engine.tick();
  while(h.engine.sourceJobs.has('healthy'))await turn();
  assert.equal(h.deliveries.length,25,'a later minute wake must replenish shared delivery capacity while another source remains busy');
  release.resolve();await Promise.all([first,next]);
 }finally{release.resolve();await first;}
});

test('a renewal expiring during verification rejects without creating a fresh lifetime',async t=>{
 const entered=deferred(),release=deferred();let hold=false,scans=0;
 const source=fixture('fixture',{snapshot:async()=>{scans++;}});
 const h=setup(t,{sources:[source],enrollmentQuietMs:5000,maxTtlMs:60000,post:async(_url,_headers,body)=>{if(hold){entered.resolve();await release.promise;}return{status:200,ok:true,body};}});
 await h.engine.subscribe(params('fixture'));h.advance(5000);await h.engine.tick();const generation=h.store.state.subscriptions[0].generation;
 h.advance(54000);hold=true;const renewing=h.engine.subscribe(params('fixture'));await entered.promise;h.advance(1001);hold=false;release.resolve();await assert.rejects(renewing,{data:{reason:'subscription_expired'}});
 assert.equal(h.store.state.subscriptions[0].generation,generation);assert.equal(h.store.state.subscriptions[0].baselinePending,false);
 await h.engine.tick();assert.equal(scans,1);assert.equal(h.store.state.subscriptions.length,0);assert.equal(h.deliveries.length,0);
});
