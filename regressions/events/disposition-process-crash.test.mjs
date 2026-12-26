import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync,readFileSync,readdirSync,existsSync} from 'node:fs';
import {spawn} from 'node:child_process';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {openSyntheticDispositions,FIXTURE_OPERATION,FIXTURE_NOTIFIED} from './disposition-process-fixture.mjs';
import {dispositionReceiptBinding} from './disposition-process-fixture.mjs';

async function killAt(t,stage){
 const directory=mkdtempSync(join(tmpdir(),'synthetic-disposition-kill-'));t.after(()=>rmSync(directory,{recursive:true,force:true}));
 const child=spawn(process.execPath,[fileURLToPath(new URL('./disposition-process-fixture.mjs',import.meta.url)),directory,stage],{env:{PATH:process.env.PATH},stdio:['ignore','pipe','pipe']});
 const exited=new Promise(resolve=>child.once('exit',(status,signal)=>resolve({status,signal})));const timeout=setTimeout(()=>child.kill('SIGKILL'),10000);
 t.after(async()=>{clearTimeout(timeout);if(child.exitCode===null&&child.signalCode===null)child.kill('SIGKILL');await exited;});
 let stderr='';child.stderr.on('data',chunk=>{stderr+=chunk;});
 const ready=await new Promise((resolve,reject)=>{
  let out='';child.stdout.on('data',chunk=>{out+=chunk;const index=out.indexOf('\n');if(index>=0)resolve(JSON.parse(out.slice(0,index)));});
  child.once('error',reject);child.once('exit',status=>reject(Error('synthetic_fixture_exited: '+status+' '+stderr)));
 });
 child.kill('SIGKILL');assert.equal((await exited).signal,'SIGKILL');assert.equal(ready.stage,stage);
 return{directory,ready};
}

for(const stage of ['checkpoint','remote_ack','receipt_temp','receipt_commit','outbox_removed'])test(`SIGKILL at ${stage} preserves event identity and receipt/ACK authority without inventing notified`,{timeout:15000},async t=>{
 const {directory,ready}=await killAt(t,stage),before=JSON.parse(readFileSync(join(directory,'state.json'),'utf8'));
 const pending=before.subscriptions[0].pending;
 assert.equal(pending.length,stage==='outbox_removed'?0:1);
 const eventId=ready.event_id??pending[0].event.eventId;
 const tempBefore=readdirSync(directory).filter(n=>n.startsWith('delivered-events.json.') && n.endsWith('.tmp'));
 if(stage==='receipt_temp')assert.equal(tempBefore.length,1,'a real killed write leaves a unique temporary');
 const f=openSyntheticDispositions(directory);t.after(()=>f.store.close());
 const hasReceipt=['receipt_commit','outbox_removed'].includes(stage);
 assert.equal(!!f.receipts.find(eventId),hasReceipt);
 await f.engine.tick();assert.equal(f.store.state.subscriptions[0].pending.length,0);
 assert.equal(f.deliveries.length,hasReceipt?0:1);
 if(f.deliveries.length)assert.equal(f.deliveries[0],eventId,'retry retains the original event ID');
 assert.equal(f.receipts.find(eventId).eventId,eventId);
 assert.equal(f.ledger.status().counts.notified,0,'remote and persisted callback acknowledgements do not attest user effects');
 if(stage==='receipt_temp')for(const name of tempBefore)assert.equal(existsSync(join(directory,name)),true,'a retry must not erase an unowned abandoned temp');
 const acks=JSON.parse(readFileSync(join(directory,'synthetic-ack-sink.json'),'utf8'));
 assert.equal(new Set(acks).size,1);assert.equal(acks.length,['remote_ack','receipt_temp'].includes(stage)?2:1);
});

for(const stage of ['claim_temp','claim_commit','effect','complete_commit','ambiguous_complete_commit'])test(`SIGKILL at ${stage} never automatically repeats an ambiguous notification effect`,{timeout:15000},async t=>{
 const {directory,ready}=await killAt(t,stage),f=openSyntheticDispositions(directory);t.after(()=>f.store.close());
 const receipt=dispositionReceiptBinding(f.receipts.entries[0]);
 const sink=join(directory,'synthetic-effect-sink.json'),before=existsSync(sink)?readFileSync(sink,'utf8'):null;
 const result=f.ledger.claim({receipt,operation_id:FIXTURE_OPERATION,intent:'notify'});
 if(stage==='claim_temp')assert.equal(result.state,'claimed','a claim not durably returned cannot have authorized an effect');
 else if(stage==='complete_commit'){
  assert.equal(result.disposition.classification,'notified');assert.deepEqual(result,ready.complete);
 }else if(stage==='ambiguous_complete_commit'){
  assert.equal(result.state,'unknown');assert.deepEqual(result,ready.complete);
  assert.deepEqual(f.ledger.complete({receipt,operation_id:FIXTURE_OPERATION,fence:ready.claim.fence,claim_token:ready.claim.claim_token,disposition:{classification:'unresolved_gap',reason:'effect_outcome_unknown'}}),result);
  const retry=f.ledger.claim({receipt,operation_id:'op_'+'a'.repeat(64),intent:'notify'});assert.notEqual(retry.state,'claimed');assert.equal(f.ledger.status().unknown_notification_effects,1);
 }else{
  assert.equal(result.state,'unknown');assert.equal(result.disposition.reason,'effect_outcome_unknown');
  assert.throws(()=>f.ledger.complete({receipt,operation_id:FIXTURE_OPERATION,fence:ready.claim.fence,claim_token:ready.claim.claim_token,disposition:FIXTURE_NOTIFIED}),{data:{reason:'disposition_claim_fenced'}});
  const retry=f.ledger.claim({receipt,operation_id:'op_'+'a'.repeat(64),intent:'notify'});assert.equal(retry.state,'completed');assert.equal(retry.disposition.reason,'effect_outcome_unknown');
 }
 await f.engine.tick();assert.equal(f.deliveries.length,0,'receipt/outbox state remains acknowledged through ledger recovery');
 assert.equal(existsSync(sink)?readFileSync(sink,'utf8'):null,before,'only the fabricated caller ever writes the synthetic effect sink');
 if(['effect','ambiguous_complete_commit'].includes(stage))assert.equal(JSON.parse(before).effects,1);
});
