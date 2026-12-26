import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,existsSync} from 'node:fs';
import {join} from 'node:path';
import {setup,SECRET,record,deferred} from './helpers.mjs';
import {EventEngine} from '../../src/events-mcp/engine.mjs';
import {EventStore} from '../../src/events-mcp/store.mjs';

test('persistent restart keeps baseline and exact pending retry while subscription TTL stays finite',async t=>{
 const sent=[];let fail=true;
 const h=setup(t,{sessionMs:null,maxTtlMs:3600000,post:async(_url,headers,body)=>{
  if(JSON.parse(body).type==='verification')return{ok:true,status:200,body};
  sent.push({headers,body});return{ok:!fail,status:fail?503:200,body:'{}'};
 }});
 const first=await h.engine.subscribe(h.params());assert.equal(Date.parse(first.refreshBefore)-h.now(),3600000);
 h.rows([record('old','v0')]);await h.engine.tick();h.rows([record('old','v0'),record('new','v1')]);h.advance(60000);await h.engine.tick();
 const saved=structuredClone(h.store.state.subscriptions[0]);h.engine.pause();h.store.close();
 assert.equal(h.engine.status().enabled,false);assert.equal(h.engine.status().session_expires_at,null);
 h.restart();assert.deepEqual(h.store.state.subscriptions[0],saved);fail=false;h.advance(60000);await h.engine.tick();
 assert.equal(sent.length,2);assert.equal(sent[0].body,sent[1].body);assert.notEqual(sent[0].headers['webhook-timestamp'],sent[1].headers['webhook-timestamp']);
 await h.engine.tick();assert.equal(sent.length,2);assert.equal(h.store.state.subscriptions[0].pending.length,0);
});

test('persistent refresh retains generation and baselines beyond a day without making TTL indefinite',async t=>{
 const h=setup(t,{sessionMs:null,maxTtlMs:3600000});await h.engine.subscribe(h.params());h.rows([record('old','v0')]);await h.engine.tick();
 const generation=h.store.state.subscriptions[0].generation;
 for(let i=0;i<50;i++){h.advance(1800000);const refreshed=await h.engine.subscribe(h.params());assert.equal(Date.parse(refreshed.refreshBefore)-h.now(),3600000);}
 h.restart();assert.equal(h.engine.status().enabled,true);assert.equal(h.store.state.subscriptions[0].generation,generation);assert.equal(h.store.state.subscriptions[0].baselinePending,false);
 await h.engine.tick();assert.equal(h.deliveries.length,0);h.rows([record('old','v0'),record('new','v1')]);h.advance(60000);await h.engine.tick();assert.equal(h.deliveries.length,1);
});

test('expired subscriptions and signing keys are pruned at persistent restart; new lifetime baselines quietly',async t=>{
 const h=setup(t,{sessionMs:null,maxTtlMs:3600000});await h.engine.subscribe(h.params());h.rows([record('old','v0')]);await h.engine.tick();
 const generation=h.store.state.subscriptions[0].generation;h.engine.pause();h.advance(3600000);h.restart();
 assert.deepEqual(h.store.state.subscriptions,[]);assert.ok(!readFileSync(join(h.directory,'state.json'),'utf8').includes(SECRET));assert.equal(h.engine.status().enabled,true);
 await h.engine.subscribe(h.params());h.rows([record('old','v0'),record('during-gap','v1')]);await h.engine.tick();assert.equal(h.deliveries.length,0);assert.notEqual(h.store.state.subscriptions[0].generation,generation);
});

test('persistent pause aborts an in-flight source and prevents writes after the lock is released',async t=>{
 const h=setup(t,{sessionMs:null,maxTtlMs:3600000}),entered=deferred();await h.engine.subscribe(h.params());
 h.source.snapshot=(_scope,{signal})=>{entered.resolve(signal);return new Promise(()=>{});};
 const work=h.engine.tick(),signal=await entered.promise,before=readFileSync(join(h.directory,'state.json'),'utf8');
 h.engine.pause();h.store.close();assert.equal(signal.aborted,true);await assert.rejects(work,{data:{reason:'source_cancelled'}});
 assert.equal(readFileSync(join(h.directory,'state.json'),'utf8'),before);assert.equal(existsSync(join(h.directory,'writer.lock')),false);
 await assert.rejects(h.engine.subscribe(h.params()),{data:{reason:'service_paused'}});h.restart();assert.equal(h.engine.status().enabled,true);
});

test('pause during a callback keeps its outbox and permits at-least-once retry without starting another send',async t=>{
 const entered=deferred(),release=deferred();let sends=0;
 const h=setup(t,{sessionMs:null,maxTtlMs:3600000,post:async(_url,_headers,body)=>{
  if(JSON.parse(body).type==='verification')return{ok:true,status:200,body};sends++;entered.resolve();await release.promise;return{ok:true,status:200,body:'{}'};
 }});
 await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('one','v1'),record('two','v2')]);h.advance(60000);
 const work=h.engine.tick();await entered.promise;h.engine.pause();h.store.close();const before=readFileSync(join(h.directory,'state.json'),'utf8');release.resolve();await assert.rejects(work,{data:{reason:'service_paused'}});
 assert.equal(sends,1);assert.equal(readFileSync(join(h.directory,'state.json'),'utf8'),before);h.restart();await h.engine.tick();assert.equal(sends,3);assert.equal(h.store.state.subscriptions[0].pending.length,0);
});

test('persistent unsubscribe and terminal end purge subscription keys; lifetime binding cannot silently change',async t=>{
 const h=setup(t,{sessionMs:null,maxTtlMs:3600000});await h.engine.subscribe(h.params());await h.engine.unsubscribe(h.params());assert.ok(!readFileSync(join(h.directory,'state.json'),'utf8').includes(SECRET));
 await h.engine.subscribe(h.params());h.engine.endSession();h.restart();assert.equal(h.engine.status().enabled,false);assert.deepEqual(h.store.state.subscriptions,[]);
 h.store.close();const store=new EventStore(h.directory);try{assert.throws(()=>new EventEngine({store,owner:'fixture-owner',sources:[h.source],now:h.now,sessionMs:1800000,maxTtlMs:3600000}),/state_binding_mismatch/);}finally{store.close();}
});
