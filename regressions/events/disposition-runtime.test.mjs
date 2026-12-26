import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,writeFileSync} from 'node:fs';
import {dispatcher} from '../../src/events-mcp/index.mjs';
import {digest} from '../../src/events-mcp/hash.mjs';
import {ledgerFixture} from './ledger-fixture.mjs';

const methods=new Map([['claim_record','claim'],['complete_record','complete'],['read_records','read']]);
const meta={'io.modelcontextprotocol/protocolVersion':'2026-07-28','io.modelcontextprotocol/clientCapabilities':{}};
function tools(f){
 const dispatch=dispatcher(f.h.engine,{dispositions:f.ledger,
  dispositionTools:[...methods.keys()].map(name=>({name})),
  callDispositionTool:(ledger,name,args)=>ledger[methods.get(name)](args)});
 const list=async()=>(await dispatch('tools/list',{_meta:meta})).tools.map(tool=>tool.name);
 const call=async(name,args={})=>JSON.parse((await dispatch('tools/call',{_meta:meta,name,arguments:args})).content[0].text);
 return {list,call};
}

test('disposition tools require a bound claim, completion and bounded readback without leaking evidence in status',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive();
 const {list,call}=tools(f);
 assert.deepEqual(await list(),['events_status',...methods.keys()]);
 const operation_id='op_'+digest('synthetic operation');
 const {fence,claim_token}=await call('claim_record',{receipt,operation_id,intent:'notify'});
 const disposition={classification:'notified',evidence:{kind:'caller_attested_private_notification',reference:'att_'+digest('fixture')}};
 const complete=await call('complete_record',{receipt,operation_id,fence,claim_token,disposition});
 assert.equal(complete.disposition.classification,'notified');
 const read=await call('read_records',{receipts:[receipt]});
 assert.equal(read.dispositions.length,1);
 assert.equal(read.dispositions[0].disposition.classification,'notified');
 const status=await call('events_status');
 assert.equal(status.dispositions.counts.notified,1);
 for(const value of [receipt.event_id,receipt.version,claim_token])assert.ok(!JSON.stringify(status).includes(value));
 for(const args of [{receipts:[]},{receipts:Array(21).fill(receipt)},{receipts:[receipt,receipt]},
  {receipts:[receipt],body:'synthetic'},{receipts:[{...receipt,unknown:'field'}]}]){
  await assert.rejects(call('read_records',args),{code:-32602});
 }
});

test('unavailable disposition storage blocks effect claims while capture and transport continue',async t=>{
 const f=ledgerFixture(t);await f.enroll();
 const corrupt='{"schema":999,"entries":[]}';
 writeFileSync(f.ledger.path,corrupt,{mode:0o600});f.restart();
 const receipt=await f.arrive(),{list,call}=tools(f);
 assert.equal(f.h.deliveries.length,1);
 assert.deepEqual(await list(),['events_status',...methods.keys()]);
 await assert.rejects(call('claim_record',{receipt,operation_id:'op_'+digest('operation'),intent:'notify'}),
  {data:{reason:'disposition_storage_unavailable'}});
 const status=await call('events_status');
 assert.equal(status.dispositions.storage,'unavailable');assert.equal(status.dispositions.new_effect_claims,'blocked');
 assert.equal(status.storage,'available');assert.equal(status.sources[0].pending,0);
 assert.equal(readFileSync(f.ledger.path,'utf8'),corrupt);
});
