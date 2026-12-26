import test from 'node:test';
import assert from 'node:assert/strict';
import {PassThrough} from 'node:stream';
import {dispatcher,listBackendEvents,serveStdio} from '../protocol.mjs';
import {EventError} from '../webhook.mjs';

const meta={'io.modelcontextprotocol/protocolVersion':'2026-07-28','io.modelcontextprotocol/clientCapabilities':{}};
const params=extra=>({_meta:meta,...extra});

test('core dispatcher validates metadata and exposes the source neutral status tool',async()=>{
 const dispatch=dispatcher();
 assert.deepEqual((await dispatch('tools/list',params())).tools.map(tool=>tool.name),['events_status']);
 await assert.rejects(dispatch('ping',{}),error=>error instanceof EventError&&error.code===-32602);
 await assert.rejects(dispatch('ping',{_meta:{...meta,'io.modelcontextprotocol/protocolVersion':'future'}}),error=>error.code===-32022);
 assert.deepEqual(await dispatch('ping',params()),{resultType:'complete'});
});

test('default engine backend retains disabled behavior and event routing',async()=>{
 const off=dispatcher();
 await assert.rejects(off('events/subscribe',params({name:'fixture.event'})),error=>error.code===-32014);
 const engine={status:()=>({enabled:true,sources:[]}),list:()=>({events:[{name:'fixture.event'}]}),subscribe:(p,c)=>({subscribed:p.name,signal:c.signal}),unsubscribe:p=>({removed:p.name})};
 const dispatch=dispatcher(engine);
 assert.deepEqual((await dispatch('events/list',params())).events,[{name:'fixture.event'}]);
 assert.equal((await dispatch('events/subscribe',params({name:'fixture.event'}))).subscribed,'fixture.event');
 assert.deepEqual(await dispatch('events/unsubscribe',params({name:'fixture.event'})),{resultType:'complete',removed:'fixture.event'});
});

test('multi backend listing combines results and reports only tolerated gaps',async()=>{
 const failure=new EventError(-32015,'source_unavailable');
 const backends=[
  {list:()=>({events:[{name:'a'}]})},
  {list:()=>{throw failure},unavailable:error=>error===failure,gap:'fixture_gap'},
  {gap:'unlisted_gap'},
 ];
 assert.deepEqual(await listBackendEvents(backends),{events:[{name:'a'}],_meta:{source_catalog_gaps:['unlisted_gap','fixture_gap']}});
 const integrity=new Error('fixture integrity issue');
 await assert.rejects(listBackendEvents([{list:()=>{throw integrity},unavailable:()=>false}]),error=>error===integrity);
 await assert.rejects(listBackendEvents([{list:()=>{throw failure},unavailable:()=>true}]),error=>error===failure);
});

test('stdio frames requests and hides unexpected error text',async t=>{
 const input=new PassThrough(),output=new PassThrough();let text='';output.on('data',chunk=>text+=chunk);
 const stop=serveStdio({input,output,dispatch:async()=>{throw new Error('fabricated private fixture text');}});t.after(stop);
 input.write('{"jsonrpc":"2.0","id":1,"method":"fixture"}\n');
 await new Promise(resolve=>setImmediate(resolve));
 const response=JSON.parse(text.trim());
 assert.equal(response.error.code,-32603);assert.equal(response.error.message,'operation_failed');
 assert.doesNotMatch(text,/fabricated private fixture text/);
});
