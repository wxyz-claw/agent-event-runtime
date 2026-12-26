import test from 'node:test';
import assert from 'node:assert/strict';
import {PassThrough} from 'node:stream';
import {dispatcher,serveStdio} from '../../src/events-mcp/protocol.mjs';
import {setup,deferred} from './helpers.mjs';

export const META={'io.modelcontextprotocol/protocolVersion':'2026-07-28','io.modelcontextprotocol/clientCapabilities':{}};
const params=value=>({...value,_meta:META});
test('unsupported versions, incomplete metadata and legacy initialization fail precisely',async()=>{
 const d=dispatcher();
 await assert.rejects(d('server/discover'),{code:-32602});
 await assert.rejects(d('server/discover',{_meta:{'io.modelcontextprotocol/protocolVersion':'2026-07-28'}}),{code:-32602});
 await assert.rejects(d('server/discover',{_meta:{...META,'io.modelcontextprotocol/protocolVersion':'2099-01-01'}}),{code:-32022,data:{supported:['2026-07-28'],requested:'2099-01-01'}});
 await assert.rejects(d('initialize',params({})),{code:-32601});
 const result=await d('server/discover',params({}));assert.equal(result.resultType,'complete');assert.equal(result._meta['io.modelcontextprotocol/serverInfo'].name,'mcp-event-service');assert.equal(result.serverInfo,undefined);assert.equal(result.capabilities.events,undefined);
 const tools=await d('tools/list',params({}));assert.equal(tools.resultType,'complete');assert.equal(tools.ttlMs,0);assert.equal(tools.cacheScope,'private');assert.equal(tools.tools[0].name,'events_status');
 assert.deepEqual(await d('events/list',params({})),{resultType:'complete',events:[]});await assert.rejects(d('events/subscribe',params({})),{data:{reason:'events_disabled'}});
});

test('MCP2 subscribed/list/call/unsubscribe successes all carry complete discriminator',async t=>{
 const h=setup(t),d=dispatcher(h.engine);const catalog=await d('events/list',params({}));assert.equal(catalog.resultType,'complete');assert.equal(catalog.events.length,3);
 const subscription=await d('events/subscribe',params(h.params()));assert.equal(subscription.resultType,'complete');
 assert.equal((await d('tools/call',params({name:'events_status'}))).resultType,'complete');
 assert.deepEqual(await d('events/unsubscribe',params(h.params())),{resultType:'complete'});
});

test('stdio cancellation suppresses response and prevents pending credential commit',async t=>{
 const entered=deferred(),release=deferred();const h=setup(t,{post:async(_u,_h,body)=>{entered.resolve();await release.promise;return{ok:true,status:200,body};}});
 const input=new PassThrough(),output=new PassThrough();let text='';output.on('data',data=>{text+=data;});const stop=serveStdio({dispatch:dispatcher(h.engine),input,output});t.after(stop);
 input.write(JSON.stringify({jsonrpc:'2.0',id:1,method:'events/subscribe',params:params(h.params())})+'\n');await entered.promise;
 input.write(JSON.stringify({jsonrpc:'2.0',method:'notifications/cancelled',params:{requestId:1}})+'\n');release.resolve();
 await new Promise(resolve=>setImmediate(resolve));await h.engine.queue;assert.equal(h.store.state.subscriptions.length,0);assert.equal(text,'');
});

test('stdio malformed/batch/duplicate/oversized requests and private exception redaction',async t=>{
 const input=new PassThrough(),output=new PassThrough(),held=deferred();let text='';output.on('data',data=>{text+=data;});
 const stop=serveStdio({input,output,dispatch:async method=>{if(method==='hold')await held.promise;throw new Error('private secret text');}});t.after(stop);
 input.write('bad-json\n[]\n');input.write(JSON.stringify({jsonrpc:'2.0',id:1,method:'hold'})+'\n');input.write(JSON.stringify({jsonrpc:'2.0',id:1,method:'hold'})+'\n');held.resolve();
 await new Promise(resolve=>setImmediate(resolve));assert.ok(text.includes('parse_error'));assert.ok(text.includes('invalid_request'));assert.ok(text.includes('request_limit_or_duplicate_id'));assert.ok(!text.includes('private secret text'));
 input.write('x'.repeat(262145));assert.ok(text.includes('request_too_large'));
});
