import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {setup,record,SECRET} from './helpers.mjs';

const semantics=deliveries=>deliveries.map(x=>x.event.data).sort((a,b)=>JSON.stringify(a).localeCompare(JSON.stringify(b)));

test('one changed subscription preserves the separate created/modified union without replay, disappearance or initialization events',async t=>{
 const separate=setup(t),combined=setup(t);
 await separate.engine.subscribe(separate.params('created'));
 await separate.engine.subscribe(separate.params('modified'));
 await combined.engine.subscribe(combined.params('changed'));
 await combined.engine.subscribe(combined.params('changed','beta'));
 const observations=[
  [record('old','v0'),record('unreadable',null)],
  [record('old','v1'),record('unreadable','v0'),record('new','v0')],
  [record('new','v0')],
  [record('old','v1'),record('unreadable','v0'),record('new','v0')],
  [record('old','v1'),record('unreadable','v1'),record('new','v1')],
 ];
 for(const rows of observations){
  separate.rows(rows);combined.rows(rows);
  separate.advance(60000);combined.advance(60000);
  await separate.engine.tick();await combined.engine.tick();
  assert.deepEqual(semantics(combined.deliveries),semantics(separate.deliveries));
 }
 assert.equal(combined.deliveries.length,4);
 assert.ok(combined.deliveries.every(x=>x.event.name==='synthetic.record.changed'));
 assert.deepEqual(new Set(combined.deliveries.map(x=>x.event.data.change_type)),new Set(['created','modified']));
 assert.equal(combined.store.state.subscriptions.find(s=>s.scope==='beta').sequence,0);
 const catalog=await combined.engine.list(),changed=catalog.events.find(e=>e.name==='synthetic.record.changed');
 assert.deepEqual(changed.payloadSchema.properties.change_type,{type:'string',enum:['created','modified']});
 assert.deepEqual(changed.inputSchema.required,['scope_id']);assert.equal(changed.inputSchema.additionalProperties,false);
 assert.deepEqual(catalog.events.find(e=>e.name==='synthetic.record.created').payloadSchema.properties.change_type,{type:'string',const:'created'});
 await assert.rejects(combined.engine.subscribe(combined.params('changed','unapproved')),{data:{reason:'scope_forbidden'}});
});

test('changed outbox survives restart and renewal without replacing its baseline, retry identity or explicit change type',async t=>{
 let fail=true;const sent=[];
 const h=setup(t,{sessionMs:null,maxTtlMs:3600000,post:async(_url,headers,body)=>{
  if(JSON.parse(body).type==='verification')return{status:200,ok:true,body};
  sent.push({headers,body,event:JSON.parse(body)});return{status:fail?503:200,ok:!fail,body:'{}'};
 }});
 const params=h.params('changed');await h.engine.subscribe(params);h.rows([record('old','v0')]);await h.engine.tick();
 h.rows([record('old','v0'),record('new','v0')]);h.advance(60000);await h.engine.tick();
 const before=structuredClone(h.store.state.subscriptions[0]);assert.equal(before.pending.length,1);
 h.restart();h.advance(60000);await h.engine.subscribe(params);
 const renewed=h.store.state.subscriptions[0];assert.equal(renewed.generation,before.generation);
 assert.deepEqual(renewed.records,before.records);assert.deepEqual(renewed.checkpoint,before.checkpoint);
 assert.equal(renewed.baselinePending,false);assert.equal(renewed.configRevision,2);assert.ok(renewed.expires>before.expires);
 fail=false;await h.engine.tick();assert.equal(sent.length,2);assert.equal(sent[0].body,sent[1].body);
 assert.equal(sent[0].headers['webhook-id'],sent[1].headers['webhook-id']);
 assert.notEqual(sent[0].headers['webhook-timestamp'],sent[1].headers['webhook-timestamp']);
 assert.equal(sent[1].event.data.change_type,'created');assert.equal(renewed.pending.length,0);
 h.rows([record('old','v0'),record('new','v1')]);h.advance(60000);await h.engine.tick();
 assert.equal(sent.length,3);assert.equal(sent[2].event.name,'synthetic.record.changed');assert.equal(sent[2].event.data.change_type,'modified');
 await h.engine.unsubscribe(h.params('created'));assert.equal(h.store.state.subscriptions.length,1);
 await h.engine.unsubscribe(params);await h.engine.unsubscribe(params);
 assert.equal(h.store.state.subscriptions.length,0);assert.ok(!readFileSync(join(h.directory,'state.json'),'utf8').includes(SECRET));
});

for(const [variant,invalid] of [['changed','changed'],['created','modified']])test(`${variant} saved outbox still rejects an incompatible change type`,async t=>{
 const h=setup(t,{post:async(_url,_headers,body)=>JSON.parse(body).type==='verification'?{status:200,ok:true,body}:{status:503,ok:false,body:'{}'}});
 await h.engine.subscribe(h.params(variant));await h.engine.tick();h.rows([record('new','v0')]);h.advance(60000);await h.engine.tick();
 const state=JSON.parse(readFileSync(join(h.directory,'state.json'),'utf8'));state.subscriptions[0].pending[0].event.data.change_type=invalid;
 writeFileSync(join(h.directory,'state.json'),JSON.stringify(state));assert.throws(()=>h.restart(),/invalid_saved_outbox/);
});
