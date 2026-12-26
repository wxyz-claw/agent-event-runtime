import test from 'node:test';
import assert from 'node:assert/strict';
import {spawnSync} from 'node:child_process';
import {setup,SECRET} from './helpers.mjs';
import {buildSource} from './build-fixture.mjs';

export function observedChangesConformance(name,make){
 test(`${name}: quiet enrollment, transient partial failure, version updates and cancellation`,async t=>{
  const f=make(t);f.rows([{id:'build-1',job:'job-1',status:'passed',commit:'fabricated-a'}]);
  await f.enroll();await f.tick();assert.equal(f.events().length,0);
  const checkpoint=structuredClone(f.subscription().checkpoint);
  f.rows([{id:'build-1',job:'job-1',status:'passed',commit:'fabricated-a'},{id:'build-2',job:'job-2',status:'failed',commit:'fabricated-b'}]);
  f.failNext();await f.tick();assert.deepEqual(f.subscription().checkpoint,checkpoint);assert.equal(f.events().length,0);
  await f.tick();assert.equal(f.events().length,1);assert.equal(f.events()[0].data.change_type,'created');
  await f.tick();assert.equal(f.events().length,1);
  f.rows([{id:'build-1',job:'job-1',status:'passed',commit:'fabricated-a'},{id:'build-2',job:'job-2',status:'passed',commit:'fabricated-b'}]);
  await f.tick();assert.equal(f.events().length,2);assert.equal(f.events()[1].data.change_type,'modified');
  assert.ok(Buffer.byteLength(JSON.stringify(f.subscription().checkpoint))<=65536);
  await f.cancel();f.rows([{id:'build-3',job:'job-3',status:'passed',commit:'fabricated-c'}]);await f.tick();assert.equal(f.events().length,2);
 });
 test(`${name}: SIGKILL/restart preserves pending event identity and never replays an acknowledged version`,async t=>{
  const f=make(t);await f.enroll();await f.tick();f.ack(false);
  f.rows([{id:'build-1',job:'job-1',status:'failed',commit:'fabricated-a'}]);await f.tick();
  const pending=structuredClone(f.subscription().pending[0].event);assert.ok(pending);
  await f.crashRestart();assert.deepEqual(f.subscription().pending[0].event,pending);
  f.ack(true);await f.tick();assert.equal(f.events().at(-1).eventId,pending.eventId);
  const attempts=f.events().length;await f.tick();assert.equal(f.events().length,attempts);
 });
}
observedChangesConformance('observed_changes/build-status',t=>{
 let rows=[],fail=false,ack=true;
 const source=buildSource({allowed:async()=>true,list:async()=>{if(fail){fail=false;throw Error('fabricated outage');}return structuredClone(rows);}});
 const h=setup(t,{sources:[source],sessionMs:null,maxTtlMs:3600000,post:async(_url,_headers,body)=>JSON.parse(body).type==='verification'?{ok:true,status:200,body}:{ok:ack,status:ack?200:503,body:'{}'}});
 // Keep attempted envelopes independent of the production transport.
 const events=[],post=h.engine.post;const attach=()=>{h.engine.post=async(...args)=>{const value=JSON.parse(args[2]);if(value.type!=='verification')events.push(value);return post(...args);};};attach();
 const params={name:'build-status.build.changed',arguments:{pipeline_id:'main'},delivery:{mode:'webhook',url:'https://receiver.example.test',secret:SECRET},ttlMs:3600000};
 return{rows:value=>{rows=value;},events:()=>events,subscription:()=>h.store.state.subscriptions[0],ack:value=>{ack=value;},failNext:()=>{fail=true;},
  enroll:()=>h.engine.subscribe(params),cancel:()=>h.engine.unsubscribe(params),tick:async()=>{h.advance(60000);await h.engine.tick();},
  async crashRestart(){
   h.store.close();
   const program=`import {EventStore} from ${JSON.stringify(new URL('../../src/events-mcp/store.mjs',import.meta.url).href)};import {EventEngine} from ${JSON.stringify(new URL('../../src/events-mcp/engine.mjs',import.meta.url).href)};import {buildSource} from ${JSON.stringify(new URL('./build-fixture.mjs',import.meta.url).href)};const store=new EventStore(process.argv[1]);new EventEngine({store,owner:'fixture-owner',sources:[buildSource({})],sessionMs:null,maxTtlMs:3600000,now:()=>Number(process.argv[2])});process.kill(process.pid,'SIGKILL');`;
   const child=spawnSync(process.execPath,['--input-type=module','-e',program,h.directory,String(h.now())],{env:{PATH:process.env.PATH},timeout:8000});assert.equal(child.signal,'SIGKILL');h.restart();attach();
  }};
});
