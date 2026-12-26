import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,SECRET,deferred,record} from './helpers.mjs';

for(const [variants,count,budget] of [[['created','modified'],38,120000],[['changed'],19,60000]])test(`one complete ${count}-filter fixture enrollment fits bounded acknowledgment time`,async t=>{
  let elapsed=0;const scopes=Array.from({length:19},(_,i)=>`scope-${i+1}`);
  const source={id:'fixture',recordType:'record',scopeKey:'scope_id',scopes,pollMs:60000,contract:'fixture_contract',authorize:async()=>{elapsed+=1200;},async snapshot(_scope,{subscriptions}){return{complete:true,
    bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,[]])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:source.contract}]))};}};
  const h=setup(t,{sources:[source],post:async(_url,_headers,body)=>{elapsed+=800;return{status:200,ok:true,body};}});
  for(const scope of scopes.slice(0,count/variants.length))for(const change of variants)await h.engine.subscribe({name:`fixture.record.${change}`,arguments:{scope_id:scope},delivery:{mode:'webhook',url:`https://receiver.example.test/${scope}/${change}`,secret:SECRET}});
  assert.equal(h.store.state.subscriptions.length,count);assert.ok(h.store.state.subscriptions.every(s=>s.baselinePending));assert.ok(elapsed<budget,`fabricated enrollment elapsed ${elapsed}ms over ${budget}ms budget`);
});

test('subscription acknowledgment verifies and commits before an asynchronous baseline starts',async t=>{
 const held=deferred(),entered=deferred();let snapshots=0,verification=0,applicationDeliveries=0;
 const source={id:'fixture',recordType:'record',scopeKey:'scope_id',scopes:['alpha'],pollMs:60000,contract:'fixture_contract',authorize:async()=>{},snapshot:async(_scope,{subscriptions})=>{snapshots++;entered.resolve();await held.promise;return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,[]])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'fixture_contract'}]))};}};
 const h=setup(t,{sources:[source],post:async(_url,_headers,body)=>{if(JSON.parse(body).type==='verification')verification++;else applicationDeliveries++;return{status:200,ok:true,body};}});
 const result=await h.engine.subscribe({name:'fixture.record.created',arguments:{scope_id:'alpha'},delivery:{mode:'webhook',url:'https://receiver.example.test',secret:SECRET}});
 assert.ok(result.id);assert.equal(verification,1);assert.equal(snapshots,0);assert.equal(h.store.state.subscriptions[0].baselinePending,true);
 const ticking=h.engine.tick();await entered.promise;
 assert.equal(h.store.state.subscriptions[0].baselinePending,true);held.resolve();await ticking;
 assert.equal(snapshots,1);assert.equal(h.store.state.subscriptions[0].baselinePending,false);assert.equal(applicationDeliveries,0);
});

test('background scans yield to enrollment and resume all scopes after a bounded quiet interval',async t=>{
 const held=deferred(),entered=deferred();let hold=false,snapshots=0,rows=[];
 const source={id:'fixture',recordType:'record',scopeKey:'scope_id',scopes:['alpha','beta'],pollMs:60000,contract:'fixture_contract',
  authorize:async scope=>{if(hold && scope==='beta'){entered.resolve();await held.promise;}},
  snapshot:async(_scope,{subscriptions})=>{snapshots++;return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,structuredClone(rows)])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'fixture_contract'}]))};}};
 const h=setup(t,{sources:[source],enrollmentQuietMs:5000});
 const params=scope=>({name:'fixture.record.changed',arguments:{scope_id:scope},delivery:{mode:'webhook',url:'https://receiver.example.test/'+scope,secret:SECRET}});
 await h.engine.subscribe(params('alpha'));h.advance(5000);await h.engine.tick();
 assert.equal(snapshots,1);assert.equal(h.deliveries.length,0);
 h.advance(60000);rows=[record('new-record','synthetic content')];hold=true;
 const enrolling=h.engine.subscribe(params('beta'));await entered.promise;
 await h.engine.tick();const duringEnrollment=snapshots;
 held.resolve();await enrolling;
 assert.equal(duringEnrollment,1,'the periodic scan must not occupy the reader while another subscription authorizes');
 await h.engine.tick();assert.equal(snapshots,1);
 h.advance(4999);await h.engine.tick();assert.equal(snapshots,1);
 h.advance(1);await h.engine.tick();
 assert.equal(snapshots,3);assert.ok(h.store.state.subscriptions.every(s=>!s.baselinePending));
 assert.equal(h.deliveries.length,1);assert.equal(h.deliveries[0].event.data.scope_id,'alpha');
 assert.equal(h.deliveries[0].event.data.change_type,'created');
});

test('enrollment arriving during poll authorization prevents the next body read',async t=>{
 const polling=deferred(),pollEntered=deferred(),enrolling=deferred(),enrollEntered=deferred();let hold=false,snapshots=0;
 const source={id:'fixture',recordType:'record',scopeKey:'scope_id',scopes:['alpha','beta'],pollMs:60000,contract:'fixture_contract',
  authorize:async scope=>{if(!hold)return;if(scope==='alpha'){pollEntered.resolve();await polling.promise;}else{enrollEntered.resolve();await enrolling.promise;}},
  snapshot:async(_scope,{subscriptions})=>{snapshots++;return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,[]])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'fixture_contract'}]))};}};
 const h=setup(t,{sources:[source],enrollmentQuietMs:5000});
 const params=scope=>({name:'fixture.record.changed',arguments:{scope_id:scope},delivery:{mode:'webhook',url:'https://receiver.example.test/'+scope,secret:SECRET}});
 await h.engine.subscribe(params('alpha'));h.advance(5000);await h.engine.tick();
 h.advance(60000);hold=true;
 const tick=h.engine.tick();await pollEntered.promise;
 const subscription=h.engine.subscribe(params('beta'));await enrollEntered.promise;
 polling.resolve();await tick;const scansBeforeEnrollmentFinished=snapshots;
 enrolling.resolve();await subscription;
 assert.equal(scansBeforeEnrollmentFinished,1,'authorization finishing does not permit a body read during enrollment');
 h.advance(5000);await h.engine.tick();assert.equal(snapshots,3);
 assert.ok(h.store.state.subscriptions.every(s=>!s.baselinePending));assert.equal(h.deliveries.length,0);
});
