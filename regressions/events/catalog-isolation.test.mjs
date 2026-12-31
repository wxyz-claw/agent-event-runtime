import {readFileSync,statSync,writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {deliveryPair,sealDelivery} from '../../src/events-mcp/delivery-continuity.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {EventError} from '../../src/events-mcp/webhook.mjs';
import {dispatcher,defaultEngineBackend} from '../../src/events-mcp/protocol.mjs';
import {setup} from './helpers.mjs';
const list=engine=>dispatcher(engine,{backends:[defaultEngineBackend(engine),{
 id:'extra',list:async()=>({events:[{name:'extra.record.ready'}]})
}]});

const meta={'io.modelcontextprotocol/protocolVersion':'2026-07-28','io.modelcontextprotocol/clientCapabilities':{}};
const params={_meta:meta};
const source=(id,authorize=async()=>{})=>({id,recordType:'message',scopeKey:'account_id',scopes:['fixture-account'],pollMs:60000,
 contract:`${id.replaceAll('-','_')}_catalog_fixture_v1`,authorize,async snapshot(){return{complete:true,bySubscription:{},checkpoints:{}};}});

test('a transient source authorization gap preserves healthy primary and secondary catalogs',async t=>{
 const h=setup(t,{sources:[source('first'),source('other-source',async()=>{throw new EventError(-32015,'reader_session_unavailable');})]});
 const result=await list(h.engine)('events/list',params);
 assert.deepEqual(result.events.map(event=>event.name),['first.message.created','first.message.modified','first.message.changed','extra.record.ready']);
 assert.deepEqual(result._meta.source_catalog_gaps,['source_unavailable:other-source']);
});

test('unexpected catalog failures are not hidden by the secondary backend merge',async t=>{
 const integrityFailure=new Error('synthetic catalog integrity failure');
 await assert.rejects(list({list:async()=>{throw integrityFailure;}})('events/list',params),error=>error===integrityFailure);
});

test('healthy catalogs remain complete and denied scopes stay omitted without a transient gap',async t=>{
 const h=setup(t,{sources:[source('first'),source('other-source')]});
 const healthy=await h.engine.list();
 assert.deepEqual(healthy.events.map(event=>event.name),[
  'first.message.created','first.message.modified','first.message.changed',
  'other-source.message.created','other-source.message.modified','other-source.message.changed'
 ]);
 assert.equal(healthy._meta,undefined);
 h.engine.sources.get('other-source').authorize=async()=>{throw new EventError(-32012,'scope_forbidden');};
 const denied=await h.engine.list();
 assert.deepEqual(denied.events.map(event=>event.name),['first.message.created','first.message.modified','first.message.changed']);
 assert.equal(denied._meta,undefined);
});

test('when every existing source is unavailable, the engine rejects and secondary backend fallback reports the catalog gap',async t=>{
 const unavailable=async()=>{throw new EventError(-32015,'reader_session_unavailable');};
 const h=setup(t,{sources:[source('first',unavailable),source('other-source',unavailable)]});
 await assert.rejects(h.engine.list(),error=>error.code===-32015 && error.data?.reason==='source_unavailable');
 const result=await list(h.engine)('events/list',params);
 assert.deepEqual(result.events.map(event=>event.name),['extra.record.ready']);
 assert.deepEqual(result._meta.source_catalog_gaps,['default_backend_unavailable']);
});

test('a catalog omits an authorization revoked while another source was pending', {timeout:4000}, async t=>{
 const fast=source('fast'),slow=source('slow');
 const h=setup(t,{sources:[fast,slow]});
 const held=Promise.withResolvers(),saved=Promise.withResolvers();
 const save=h.store.save.bind(h.store);
 t.mock.method(h.store,'save',()=>{save();saved.resolve();});
 slow.authorize=()=>held.promise;
 const pending=h.engine.list();
 try{
  await saved.promise;
  fast.authorize=async()=>{throw new EventError(-32012,'scope_forbidden');};
  await assert.rejects(h.engine.authorize(fast,fast.scopes[0]),{code:-32012});
 }finally{held.resolve();}
 const result=await pending;
 assert.deepEqual(result.events.map(x=>x.name),['slow.message.created','slow.message.modified','slow.message.changed']);
});

test('warm catalog scopes authorize individually but share one unchanged publication',async t=>{
 let calls=0;
 const sources=Array.from({length:5},(_,i)=>source('catalog-'+i,async()=>{calls++;}));
 const h=setup(t,{sources});
 const expected=await h.engine.list();
 const save=t.mock.method(h.store,'save');
 const again=await h.engine.list();
 assert.deepEqual(again,expected);
 assert.equal(calls,10);
 assert.equal(save.mock.callCount(),1);
});

test('a slow second backend cannot publish an earlier authorization after the owner changes', {timeout:4000}, async t=>{
 let binding='a'.repeat(64);
 const first={...source('first',async()=>({pendingBinding:binding})),pendingBinding:()=>binding};
 const h=setup(t,{sources:[first]});
 const held=Promise.withResolvers(),ready=Promise.withResolvers();
 const backend=defaultEngineBackend(h.engine);
 const dispatch=dispatcher(h.engine,{backends:[
  {...backend,list:async()=>{const result=await backend.list();ready.resolve();return result;}},
  {id:'extra',list:()=>held.promise}
 ]});
 const pending=dispatch('events/list',params);
 try{
  await ready.promise;
  binding='b'.repeat(64);
  await h.engine.authorize(first,first.scopes[0]);
 }finally{held.resolve({events:[{name:'extra.record.ready'}]});}
 assert.deepEqual((await pending).events,[{name:'extra.record.ready'}]);
});

test('late catalog grants start a distinct publication and a failed shared save fences discovery',{timeout:4000},async t=>{
 const fast=source('fast'),slow=source('slow');
 const h=setup(t,{sources:[fast,slow]});
 const expected=await h.engine.list();
 const saved=Promise.withResolvers(),held=Promise.withResolvers();
 slow.authorize=()=>held.promise;
 const save=h.store.save.bind(h.store);
 const calls=t.mock.method(h.store,'save',()=>{save();saved.resolve();});
 const pending=h.engine.list();
 try{await saved.promise;}finally{held.resolve();}
 assert.deepEqual(await pending,expected);
 assert.equal(calls.mock.callCount(),2);
 calls.mock.mockImplementation(()=>{throw Error('synthetic disk fault');});
 await assert.rejects(h.engine.list(),{code:-32015,data:{reason:'storage_uncertain_restart_required'}});
 assert.equal(h.engine.storageFault,true);
});

test('a later transient denial invalidates just that catalog scope and reports its gap',{timeout:4000},async t=>{
 const first=source('first'),second=source('second');
 const h=setup(t,{sources:[first,second]});
 await h.engine.list();
 const held=Promise.withResolvers(),saved=Promise.withResolvers();
 const save=h.store.save.bind(h.store);
 t.mock.method(h.store,'save',()=>{save();saved.resolve();});
 second.authorize=()=>held.promise;
 const pending=h.engine.list();
 try{
  await saved.promise;
  first.authorize=async()=>{throw new EventError(-32015,'reader_session_unavailable');};
  await assert.rejects(h.engine.authorize(first,first.scopes[0]),{code:-32015});
 }finally{held.resolve();}
 const result=await pending;
 assert.deepEqual(result.events.map(e=>e.name),['second.message.created','second.message.modified','second.message.changed']);
 assert.deepEqual(result._meta.source_catalog_gaps,['source_unavailable:first']);
});

test('two overlapping catalog requests share neither a save nor authorization results',async t=>{
 let calls=0;
 const h=setup(t,{sources:['first','second'].map(id=>source(id,async()=>{calls++;}))});
 const expected=await h.engine.list();
 const save=t.mock.method(h.store,'save');
 assert.deepEqual(await Promise.all([h.engine.list(),h.engine.list()]),[expected,expected]);
 assert.equal(calls,6);
 assert.equal(save.mock.callCount(),2);
});

test('composite revalidation can only narrow the host catalog and keeps its gaps',{timeout:4000},async t=>{
 const first={...source('first'),scopes:['alpha','beta','gamma']};
 const h=setup(t,{sources:[first]});
 const backend=defaultEngineBackend(h.engine);
 let held=Promise.withResolvers(),ready=Promise.withResolvers();
 const narrowed={...backend,list:async()=>{
  const view=await backend.list();
  view.events=view.events.slice(0,1);
  view.events[0].description='fixture restriction';
  view.events[0].inputSchema.properties.account_id.enum=['alpha','gamma'];
  view._meta={source_catalog_gaps:['host_restricted']};
  ready.resolve();
  return view;
 }};
 const extra={id:'extra',list:()=>held.promise};
 const request=()=>dispatcher(h.engine,{backends:[narrowed,extra]})('events/list',params);
 const check=(result,visible)=>{
  assert.deepEqual(result.events.map(e=>e.name),['first.message.created','extra.record.ready']);
  assert.deepEqual(result.events[0].inputSchema.properties.account_id.enum,visible);
  assert.equal(result.events[0].description,'fixture restriction');
  assert.deepEqual(result._meta.source_catalog_gaps,['host_restricted']);
 };
 const pending=request();
 try{
  await ready.promise;
  first.authorize=async scope=>{if(scope==='gamma')throw new EventError(-32012,'scope_forbidden');};
  await assert.rejects(h.engine.authorize(first,'gamma'),{code:-32012});
 }finally{held.resolve({events:[{name:'extra.record.ready'}]});}
 check(await pending,['alpha']);
 first.authorize=async()=>{};
 check(await request(),['alpha','gamma']);
 held=Promise.withResolvers();ready=Promise.withResolvers();
 const losing=request();
 try{
  await ready.promise;
  first.authorize=async()=>{throw new EventError(-32015,'reader_session_unavailable');};
  for(const scope of first.scopes)await assert.rejects(h.engine.authorize(first,scope),{code:-32015});
 }finally{held.resolve({events:[{name:'extra.record.ready'}]});}
 const result=await losing;
 assert.deepEqual(result.events,[{name:'extra.record.ready'}]);
 assert.deepEqual(result._meta.source_catalog_gaps,['host_restricted','default_backend_unavailable']);
});

test('overlapping catalogs retain a newer transient gap and omit a genuinely denied scope', {timeout:5000},async t=>{
 for(const [peer,denied] of [[true,false],[false,false],[true,true]]){
  const first=source('first'),sources=peer?[first,source('second')]:[first];
  const h=setup(t,{sources});
  const dispatch=dispatcher(h.engine);
  const request=()=>dispatch('events/list',params);
  await request();
  const entered=Promise.withResolvers(),release=Promise.withResolvers();
  first.authorize=async()=>{entered.resolve();await release.promise;};
  const earlier=request();
  await entered.promise;
  first.authorize=async()=>{throw denied?new EventError(-32012,'scope_forbidden'):new EventError(-32015,'reader_session_unavailable');};
  const check=async pending=>{
   if(!peer){
    await assert.rejects(pending,e=>e.code===-32015 && e.data.reason==='source_unavailable' && e.data.source==='first');
    return;
   }
   const result=await pending;
   assert.deepEqual(result.events.map(e=>e.name),['second.message.created','second.message.modified','second.message.changed']);
   assert.deepEqual(result._meta?.source_catalog_gaps,denied?undefined:['source_unavailable:first']);
  };
  try{await check(request());}finally{release.resolve();}
  await check(earlier);
 }
});

test('identical enrolled catalogs verify the sealed pair without rewriting or cloning state',async t=>{
 let calls=0;
 const sources=Array.from({length:5},(_,i)=>source('feed-'+i,async()=>{calls++;}));
 const h=setup(t,{sources,sessionMs:null});
 h.store.close();sealDelivery(h.directory,deliveryPair(h.directory));h.restart();
 const list=()=>dispatcher(h.engine)('events/list',params);
 const expected=await list();
 const files=['state.json','delivery-continuity.json'].map(name=>join(h.directory,name));
 const snapshot=()=>files.map(path=>[statSync(path).ino,readFileSync(path,'utf8')]);
 const before=snapshot();
 const publish=t.mock.method(h.store.continuity,'publish');
 const clone=globalThis.structuredClone;
 let copies=0;
 t.mock.method(globalThis,'structuredClone',(value,...args)=>{
  if(value===h.store.state)copies++;
  return clone(value,...args);
 });
 assert.deepEqual(await Promise.all([list(),list()]),[expected,expected]);
 assert.equal(calls,15);
 assert.equal(publish.mock.callCount(),0);
 assert.equal(copies,0);
 assert.deepEqual(snapshot(),before);
 // A genuine transition and its recovery still require durable publication.
 sources[0].authorize=async()=>{throw new EventError(-32015,'source_unavailable');};
 assert.deepEqual((await list())._meta.source_catalog_gaps,['source_unavailable:feed-0']);
 assert.equal(publish.mock.callCount(),1);
 sources[0].authorize=async()=>{};
 assert.deepEqual(await list(),expected);
 assert.equal(publish.mock.callCount(),2);
 // The authorization branch alone cannot prove that every byte is clean.
 const key=Object.keys(h.store.state.access)[0];
 const epoch=++h.store.state.access[key].epoch;
 assert.deepEqual(await list(),expected);
 assert.equal(publish.mock.callCount(),3);
 h.restart();assert.equal(h.store.state.access[key].epoch,epoch);
 assert.deepEqual((await list()).events,expected.events);
});

test('warm discovery refuses an externally changed seal, state, receipt or lease',async t=>{
 for(const target of ['delivery-continuity.json','state.json','delivered-events.json','lease']){
  const h=setup(t,{sources:[source('feed')],sessionMs:null});
  h.store.close();sealDelivery(h.directory,deliveryPair(h.directory));h.restart();
  await h.engine.list();
  if(target==='lease')t.mock.method(h.store.lease,'assertHeld',()=>{throw Error('lease lost');});
  else{
   const path=join(h.directory,target);
   const bytes=target==='delivered-events.json'?'{}':readFileSync(path,'utf8').replace('{','[');
   writeFileSync(path,bytes,{mode:0o600});
  }
  await assert.rejects(h.engine.list(),{code:-32015,data:{reason:'storage_uncertain_restart_required'}},target);
  assert.equal(h.engine.storageFault,true);
 }
});
