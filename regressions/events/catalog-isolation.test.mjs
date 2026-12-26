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
