import test from 'node:test';
import assert from 'node:assert/strict';
import {randomBytes} from 'node:crypto';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {EventEngine} from '../engine.mjs';
import {EventStore} from '../store.mjs';
import {EventError} from '../webhook.mjs';
import {deliveryRetryDelay} from '../retry-delay.mjs';

const key=()=>'whsec_'+randomBytes(32).toString('base64');
async function fixture(t,respond){
  let store,engine,now=Date.UTC(2026,1,1),reads=0,revision=0;
  const directory=mkdtempSync(join(tmpdir(),'events-delivery-'));
  t.after(()=>{store?.close();rmSync(directory,{recursive:true,force:true});});
  const sent=[];
  const source={
    id:'build',recordType:'job',scopeKey:'project',scopes:['demo'],contract:'build_v1',pollMs:60000,
    async authorize(){},
    async snapshot(_scope,{subscriptions}){
      reads++;
      const rows=revision?[{id:'build',version:String(revision).repeat(64)}]:[];
      return {complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,rows])),
        checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'build_v1',revision}]))};
    }
  };
  const post=async(_url,headers,body)=>{
    if(JSON.parse(body).type==='verification')return {ok:true,body};
    sent.push({headers,body});
    return respond(sent.length);
  };
  function open(){
    store?.close();
    store=new EventStore(directory);
    engine=new EventEngine({store,owner:'fixture',sources:[source],post,now:()=>now,sessionMs:null,maxTtlMs:7200000});
  }
  open();
  const params={name:'build.job.changed',arguments:{project:'demo'},delivery:{mode:'webhook',url:'https://example.test',secret:key()}};
  await engine.subscribe(params);
  await engine.tick();
  revision++;
  return {get engine(){return engine;},get sub(){return store.state.subscriptions[0];},source,
    get reads(){return reads;},get now(){return now;},advance:ms=>now+=ms,open,params,sent,
    wake:()=>engine.wakeSource('build','demo')};
}

test('push wakes reauthorize, respect backoff and preserve an uncertain cursor',async t=>{
  const f=await fixture(t,()=>({ok:true,status:200}));
  const saved=structuredClone(f.sub.checkpoint);
  f.source.authorize=async()=>{throw new EventError(-32015,'source_deadline_exceeded');};
  assert.deepEqual(await f.wake(),{outcome:'deferred'});
  assert.equal(f.reads,1);
  assert.deepEqual(f.sub.checkpoint,saved);
  f.source.authorize=async()=>{};
  assert.deepEqual(await f.wake(),{outcome:'deferred'});
  f.advance(60000);
  assert.deepEqual(await f.wake(),{outcome:'committed'});
  assert.equal(f.sent.length,1);
  assert.deepEqual(await f.wake(),{outcome:'committed'});
  assert.equal(f.sent.length,1);
  await assert.rejects(f.engine.wakeSource('build','wrong'),{code:-32602});
  f.engine.quiesceScans();
  assert.deepEqual(await f.wake(),{outcome:'deferred'});
  assert.equal(f.reads,3);
});

test('server hints on 429 and 503 extend bounded backoff and survive restart',async t=>{
  const f=await fixture(t,n=>n===1?{ok:false,status:429,retryAfter:'180'}:{ok:true,status:200});
  await f.wake();
  assert.equal(f.sub.pending[0].nextAttempt,f.now+180000);
  f.open();
  f.advance(179999);await f.engine.tick();assert.equal(f.sent.length,1);
  f.advance(1);await f.engine.tick();assert.equal(f.sent[0].body,f.sent[1].body);
  assert.equal(f.sub.pending.length,0);
  for(const [status,hint,expected] of [[503,'99999',3600000],[503,'3',60000],[500,'180',60000],
    [429,'1.5',60000],[503,'tomorrow',60000],[503,new Date(f.now+240000).toUTCString(),240000]]){
    assert.equal(deliveryRetryDelay({status,retryAfter:hint},1,f.now),expected);
  }
});

test('a verified same-URL key rotation preserves a late ACK without resending',async t=>{
  const entered=Promise.withResolvers(),resume=Promise.withResolvers();
  const f=await fixture(t,async n=>{
    if(n===1){entered.resolve();await resume.promise;}
    return {ok:true,status:204};
  });
  const pending=f.wake();
  await Promise.race([entered.promise,pending.then(()=>assert.fail('callback never started'))]);
  try{
    assert.deepEqual(await f.wake(),{outcome:'busy'});
    await f.engine.subscribe({...f.params,delivery:{...f.params.delivery,secret:key()}});
  }finally{resume.resolve();}
  await pending;
  assert.equal(f.sub.pending.length,0);
  f.open();
  await f.engine.tick();
  assert.equal(f.sent.length,1);
});

test('redrive requires a current generation and revision and only requeues an existing dead letter',async t=>{
  const f=await fixture(t,n=>n===1?{ok:false,status:413}:{ok:true,status:200});
  await f.wake();
  const {id,generation,configRevision:revision,pending}=f.sub;
  assert.equal(pending[0].dead,true);
  const [handle]=f.engine.deadLetters();
  assert.deepEqual(handle,{id,generation,revision,eventId:pending[0].event.eventId,attempts:1});
  await assert.rejects(f.engine.redriveDelivery({...handle,generation:'stale'}),{code:-32014});
  await f.engine.subscribe(f.params);
  await assert.rejects(f.engine.redriveDelivery(handle),{code:-32014});
  handle.revision++;
  assert.deepEqual(await f.engine.redriveDelivery(handle),{redriven:1});
  assert.equal(f.sent.length,1);
  f.open();
  await assert.rejects(f.engine.redriveDelivery(handle),{code:-32602});
  await f.engine.tick();
  assert.equal(f.sent[0].body,f.sent[1].body);
  await assert.rejects(f.engine.redriveDelivery(handle),{code:-32602});
});
