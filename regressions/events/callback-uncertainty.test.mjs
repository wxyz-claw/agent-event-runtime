// The fabricated receiver accepts the second event but its reply never reaches
// Events. This is a genuinely unknown outcome, with no persisted ACK to settle.
import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,readFileSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {openFixture} from './recovery-fixture.mjs';
import {EventError} from '../../src/events-mcp/webhook.mjs';
import {digest} from '../../src/events-mcp/hash.mjs';
import {record,SECRET} from './helpers.mjs';

async function lostReply(t){
  t.mock.timers.enable({apis:['Date','setTimeout','setInterval'],now:Date.UTC(2026,11,26)});
  const root=mkdtempSync(join(tmpdir(),'fabricated-unknown-callback-'));
  const state=join(root,'state');
  const accepted=[];
  let runtime,rows=[];
  t.after(()=>{try{runtime?.stop();}finally{rmSync(root,{recursive:true,force:true});}});
  const disk=()=>JSON.parse(readFileSync(join(state,'state.json'),'utf8')).subscriptions[0];
  function open(){
    runtime=openFixture(state);
    const source=runtime.engine.sources.get('synthetic');
    source.authorize=async()=>{};
    source.snapshot=async(_scope,{subscriptions})=>({
      complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,structuredClone(rows)])),
      checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:source.contract}]))
    });
    runtime.engine.post=async(_url,headers,body)=>{
      if(JSON.parse(body).type==='verification')return{ok:true,status:200,body};
      accepted.push({id:headers['webhook-id'],bodyHash:digest(body),timestamp:headers['webhook-timestamp']});
      if(accepted.length===2)throw new EventError(-32015,'timeout');
      return{ok:true,status:200,body:'{}'};
    };
  }
  // Advance wall time without firing the background interval. Drive each tick explicitly.
  async function tickAt(at){t.mock.timers.setTime(at);await runtime.engine.tick();}
  open();
  await runtime.engine.subscribe({name:'synthetic.record.changed',arguments:{scope_id:'alpha'},
    delivery:{mode:'webhook',url:'https://receiver.example.test',secret:SECRET},ttlMs:3600000});
  await tickAt(Date.now()+6000);
  assert.equal(accepted.length,0);
  // An intact proof for the previous event in this generation must survive.
  rows=[record('122','fabricated earlier arrival')];
  await tickAt(disk().nextPoll);
  assert.equal(accepted.length,1);
  const [prior]=runtime.readDeliveries({}).deliveries;
  assert.equal(prior.eventId,accepted[0].id);
  assert.equal(prior.proof,'callback_acknowledged');
  rows.push(record('123','fabricated arrival'));
  await tickAt(disk().nextPoll);
  assert.equal(accepted.length,2);
  assert.notEqual(accepted[1].id,prior.eventId);
  const {generation,pending,expires}=disk();
  assert.equal(generation,prior.generation);
  assert.equal(pending.length,1);
  const [{event,attempts,nextAttempt}]=pending;
  assert.equal(attempts,1);
  assert.equal(nextAttempt,Date.now()+60000);
  assert.equal(accepted[1].id,event.eventId);
  assert.equal(accepted[1].bodyHash,digest(JSON.stringify(event)));
  assert.deepEqual(runtime.readDeliveries({}).deliveries,[prior]);
  runtime.stop();
  open();
  assert.equal(disk().generation,generation);
  assert.deepEqual(disk().pending,pending);
  assert.deepEqual(runtime.readDeliveries({}).deliveries,[prior]);
  return{runtime,disk,accepted,nextAttempt,expires,tickAt,pending,generation,prior};
}

test('unknown callback after remote acceptance retries at the persisted deadline with identical ID and bytes',async t=>{
  const {runtime,disk,accepted,nextAttempt,tickAt,pending,generation,prior}=await lostReply(t);
  await tickAt(nextAttempt-1);
  assert.equal(accepted.length,2);
  assert.deepEqual(disk().pending,pending);
  await tickAt(nextAttempt);
  assert.equal(accepted.length,3);
  assert.equal(accepted[2].id,accepted[1].id);
  assert.equal(accepted[2].bodyHash,accepted[1].bodyHash);
  assert.notEqual(accepted[2].timestamp,accepted[1].timestamp);
  assert.deepEqual(disk().pending,[]);
  const {deliveries}=runtime.readDeliveries({});
  assert.equal(deliveries.length,2);
  assert.deepEqual(deliveries[1],prior);
  assert.equal(deliveries[0].eventId,accepted[1].id);
  assert.equal(deliveries[0].generation,generation);
  assert.equal(deliveries[0].proof,'callback_acknowledged');
  assert.equal(deliveries[0].confirmedAt,new Date(nextAttempt).toISOString());
  assert.equal(runtime.dispositions.status().counts.notified,0);
});

test('unknown callback after restart cannot retry under revoked source authorization',async t=>{
  const {runtime,disk,accepted,nextAttempt,tickAt,pending}=await lostReply(t);
  runtime.engine.sources.get('synthetic').authorize=async()=>{throw new EventError(-32012,'scope_revoked');};
  await tickAt(nextAttempt);
  assert.equal(accepted.length,2);
  assert.equal(disk().blocked,true);
  assert.deepEqual(runtime.readDeliveries({}).deliveries,[]);
  assert.deepEqual(disk().pending,pending);
});

test('unknown callback after restart cannot retry at subscription expiry',async t=>{
  const {runtime,disk,accepted,expires,tickAt}=await lostReply(t);
  await tickAt(expires);
  assert.equal(accepted.length,2);
  assert.equal(disk(),undefined);
  assert.deepEqual(runtime.readDeliveries({}).deliveries,[]);
});
