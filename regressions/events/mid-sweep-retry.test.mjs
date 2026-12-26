import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,SECRET,deferred} from './helpers.mjs';
import {failureLane} from '../../src/events-mcp/catalog.mjs';
import {EventError} from '../../src/events-mcp/webhook.mjs';

test('an eligible failed scope gets a bounded retry before the remaining sweep finishes',async t=>{
 const entered=deferred(),release=deferred(),calls=[];let fail=false;
 const source={id:'fixture',recordType:'record',failures:[failureLane(['reader_unavailable'],['reader_unavailable'])],scopeKey:'scope_id',scopes:['alpha','beta','gamma'],pollMs:60000,contract:'fixture_contract',authorize:async()=>{},
  async snapshot(scope,{subscriptions}){
   if(fail){calls.push(scope);if(scope==='alpha' && calls.filter(x=>x==='alpha').length===1)throw new EventError(-32015,'reader_unavailable');
    if(scope==='beta')h.advance(60000);if(scope==='gamma'){entered.resolve();await release.promise;}}
   return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,[]])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'fixture_contract'}]))};
  }};
 const h=setup(t,{sources:[source]});
 for(const scope of source.scopes)await h.engine.subscribe({name:'fixture.record.changed',arguments:{scope_id:scope},delivery:{mode:'webhook',url:'https://receiver.example.test/'+scope,secret:SECRET}});
 await h.engine.tick();h.advance(60000);fail=true;const ticking=h.engine.tick();await entered.promise;
 try{assert.deepEqual(calls,['alpha','beta','alpha','gamma']);assert.equal(h.store.state.subscriptions.find(s=>s.scope==='alpha').failures,0);}
 finally{release.resolve();await ticking;}
 assert.ok(h.store.state.subscriptions.every(s=>!s.baselinePending));assert.equal(h.deliveries.length,0);
});

test('persistent transient failures get at most two attempts per scope in a sweep',async t=>{
 let failing=false;const counts={alpha:0,beta:0};
 const source={id:'fixture',recordType:'record',failures:[failureLane(['reader_unavailable'],['reader_unavailable'])],scopeKey:'scope_id',scopes:['alpha','beta'],pollMs:60000,contract:'fixture_contract',authorize:async()=>{},async snapshot(scope,{subscriptions}){
  if(failing){counts[scope]++;h.advance(120000);throw new EventError(-32015,'reader_unavailable');}
  return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,[]])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'fixture_contract'}]))};
 }};
 const h=setup(t,{sources:[source]});for(const scope of source.scopes)await h.engine.subscribe({name:'fixture.record.changed',arguments:{scope_id:scope},delivery:{mode:'webhook',url:'https://receiver.example.test/'+scope,secret:SECRET}});
 await h.engine.tick();h.advance(60000);failing=true;await h.engine.tick();
 assert.deepEqual(counts,{alpha:2,beta:2});assert.equal(h.store.state.subscriptions.length,2);assert.ok(h.store.state.subscriptions.every(s=>!s.baselinePending));
});

test('eligible failures are ordered by retry time before the normal poll deadline',async t=>{
 const calls=[];let failing;
 const source={id:'fixture',recordType:'record',failures:[failureLane(['reader_unavailable'],['reader_unavailable'])],scopeKey:'scope_id',scopes:['alpha','beta'],pollMs:300000,contract:'fixture_contract',
  async authorize(scope){if(scope===failing)throw new EventError(-32015,'reader_unavailable');},
  async snapshot(scope,{subscriptions}){
   calls.push(scope);
   return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,[]])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'fixture_contract'}]))};
  }};
 const h=setup(t,{sources:[source]});
 const params=scope=>({name:'fixture.record.changed',arguments:{scope_id:scope},delivery:{mode:'webhook',url:'https://receiver.example.test/'+scope,secret:SECRET}});
 for(const scope of source.scopes)await h.engine.subscribe(params(scope));
 await h.engine.tick();calls.length=0;
 h.advance(30000);failing='beta';await assert.rejects(h.engine.authorize(source,'beta'),e=>e.code===-32015);
 h.advance(30000);failing='alpha';await assert.rejects(h.engine.authorize(source,'alpha'),e=>e.code===-32015);
 h.advance(70000);failing=undefined;await h.engine.tick();
 assert.deepEqual(calls,['beta','alpha']);assert.ok(h.store.state.subscriptions.every(s=>s.failures===0 && !s.baselinePending));
 assert.equal(h.deliveries.length,0);
});
