import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,writeFileSync,lstatSync} from 'node:fs';
import {join} from 'node:path';
import {EventError} from '../../src/events-mcp/webhook.mjs';
import {SourceDeferredError,isSourceDeferred} from '../../src/events-mcp/source-scheduling.mjs';
import {setup,SECRET,SECRET2,record,deferred} from './helpers.mjs';
import {EventEngine} from '../../src/events-mcp/engine.mjs';
import {EventStore} from '../../src/events-mcp/store.mjs';
import {syntheticSource} from './helpers.mjs';

test('new session captures one start time even while the clock advances between calls',()=>{
 let clock=Date.UTC(2026,9,2);const store={state:{schema:1,subscriptions:[]},save(){}};
 const source=syntheticSource({startedAt:()=>store.state.session.startedAt,now:()=>clock});
 const engine=new EventEngine({store,owner:'fixture-owner',sources:[source],now:()=>clock++});
 assert.equal(store.state.session.expiresAt-store.state.session.startedAt,1800000);assert.equal(engine.status().enabled,true);
});

test('writer lock, foreign source bindings and legacy state require explicit recovery',async t=>{
 const h=setup(t);assert.throws(()=>new EventStore(h.directory),{code:'EEXIST'});
 h.store.close();let store=new EventStore(h.directory);
 assert.throws(()=>new EventEngine({store,owner:'different-owner',sources:[h.source],now:h.now,maxTtlMs:7200000,sessionMs:7200000}),/state_binding_mismatch/);store.close();
 writeFileSync(join(h.directory,'state.json'),JSON.stringify({schema:1,subscriptions:[],mode:'legacy',oldAccess:{}}));store=new EventStore(h.directory);
 assert.throws(()=>new EventEngine({store,owner:'fixture-owner',sources:[h.source],now:h.now,maxTtlMs:7200000,sessionMs:7200000}),/legacy_state_requires_review/);store.close();
});

test('independent baselines, stable versions, disappearance/unread-equivalent observations and filter isolation',async t=>{
 const h=setup(t);h.rows([record('old','v0')]);
 const a=await h.engine.subscribe(h.params()),b=await h.engine.subscribe(h.params('modified')),beta=await h.engine.subscribe(h.params('created','beta'));
 await h.engine.tick();assert.equal(h.deliveries.length,0);
 h.rows([record('new','v1'),record('old','v0')]);h.advance(60000);await h.engine.tick();
 assert.equal(h.deliveries.length,1);assert.equal(h.deliveries[0].event.name,'synthetic.record.created');
 assert.deepEqual(Object.keys(h.deliveries[0].event.data).sort(),['source','scope_id','record_id','version','change_type','observed_at'].sort());
 h.restart();h.advance(60000);await h.engine.tick();assert.equal(h.deliveries.length,1);
 h.rows([record('new','v2')]);h.advance(60000);await h.engine.tick();assert.equal(h.deliveries.length,2);assert.equal(h.deliveries[1].event.name,'synthetic.record.modified');
 h.rows([record('new','v2'),record('old','v0')]);h.advance(60000);await h.engine.tick();assert.equal(h.deliveries.length,2);
 assert.notEqual(a.id,b.id);assert.notEqual(a.id,beta.id);
 await h.engine.unsubscribe(h.params());await h.engine.unsubscribe(h.params());h.rows([record('newer','v3')]);h.advance(60000);await h.engine.tick();assert.equal(h.deliveries.length,2);
});

test('later subscription has its own baseline and null versions initialize silently without forgetting a known version',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());h.rows([record('old',null)]);await h.engine.tick();
 h.rows([record('old','known'),record('new','v1')]);h.advance(60000);await h.engine.tick();assert.equal(h.deliveries.length,1);
 await h.engine.subscribe({...h.params('modified'),delivery:{...h.params().delivery,url:'https://second.example.test'}});
 h.advance(60000);await h.engine.tick();assert.equal(h.deliveries.length,1);
 h.rows([record('old',null),record('new','v1')]);h.advance(60000);await h.engine.tick();
 assert.equal(h.store.state.subscriptions[0].records.old,record('old','known').version);
});

test('Engine verification and delivery carry the subscribed ID in the callback header',async t=>{
 const h=setup(t),post=t.mock.method(h.engine,'post');
 const {id}=await h.engine.subscribe(h.params());
 assert.match(id,/^sub_[a-f0-9]{64}$/);
 assert.equal(h.store.state.subscriptions[0].id,id);
 assert.deepEqual(post.mock.calls.map(call=>call.arguments[1]['X-MCP-Subscription-Id']),[id]);
 await h.engine.tick();
 h.rows([record('one','v1')]);h.advance(60000);await h.engine.tick();
 assert.deepEqual(h.deliveries.map(({headers})=>headers['X-MCP-Subscription-Id']),[id]);
});

test('durable outbox retries exact identity/body after restart with fresh signing time',async t=>{
 const sent=[];let fail=true;
 const h=setup(t,{post:async(_url,headers,body)=>{if(JSON.parse(body).type==='verification')return{ok:true,status:200,body};sent.push({headers,body});return{ok:!fail,status:fail?503:200,body:'{}'};}});
 await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('one','v1')]);h.advance(60000);await h.engine.tick();
 const saved=JSON.parse(readFileSync(join(h.directory,'state.json'),'utf8'));assert.equal(saved.subscriptions[0].pending.length,1);
 h.restart();fail=false;h.advance(60000);await h.engine.tick();assert.equal(sent.length,2);assert.equal(sent[0].body,sent[1].body);
 assert.equal(sent[0].headers['webhook-id'],sent[1].headers['webhook-id']);assert.notEqual(sent[0].headers['webhook-timestamp'],sent[1].headers['webhook-timestamp']);
 assert.equal(h.store.state.subscriptions[0].pending.length,0);await h.engine.tick();assert.equal(sent.length,2);
});

test('uncertain scan retains checkpoint/version/outbox and verified retry retains a gap warning',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());h.rows([record('old','v0')]);await h.engine.tick();
 const before=structuredClone(h.store.state.subscriptions[0]);const snapshot=h.source.snapshot;
 h.source.snapshot=async()=>({complete:false});h.advance(60000);await h.engine.tick();
 const paused=h.store.state.subscriptions[0];assert.deepEqual(paused.records,before.records);assert.deepEqual(paused.checkpoint,before.checkpoint);assert.deepEqual(paused.pending,before.pending);
 assert.equal(paused.readRetryAt-h.now(),1800000);assert.equal(h.engine.status().sources[0].coverage,'gap_review_required');
 h.source.snapshot=snapshot;h.advance(1800000);h.rows([record('new','v1')]);await h.engine.tick();
 assert.equal(h.deliveries.length,1);assert.equal(h.engine.status().sources[0].coverage,'gap_review_required');
});

test('unseen re-created subscription uses a new lifetime event identity',async t=>{
 const h=setup(t);const first=await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('one','v')]);h.advance(60000);await h.engine.tick();
 const id=h.deliveries[0].event.eventId;await h.engine.unsubscribe(h.params());h.rows([]);
 const next=await h.engine.subscribe(h.params());assert.equal(first.id,next.id);await h.engine.tick();h.rows([record('one','v')]);h.advance(60000);await h.engine.tick();assert.notEqual(id,h.deliveries[1].event.eventId);
});

test('unsubscribe invalidates pending verification without waiting for callback',async t=>{
 const entered=deferred(),release=deferred();const h=setup(t,{post:async(_u,_h,body)=>{entered.resolve();await release.promise;return{ok:true,status:200,body};}});
 const pending=h.engine.subscribe(h.params());await entered.promise;await h.engine.unsubscribe(h.params());release.resolve();
 await assert.rejects(pending,{data:{reason:'subscription_cancelled'}});assert.equal(h.store.state.subscriptions.length,0);
});

test('unsubscribe during callback prevents later sends and resurrection',async t=>{
 const entered=deferred(),release=deferred();let sends=0;
 const h=setup(t,{post:async(_u,_h,body)=>{if(JSON.parse(body).type==='verification')return{ok:true,status:200,body};sends++;entered.resolve();await release.promise;return{ok:true,status:200,body:'{}'};}});
 await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('one','1'),record('two','2')]);h.advance(60000);
 const tick=h.engine.tick();await entered.promise;await h.engine.unsubscribe(h.params());release.resolve();await tick;
 assert.equal(sends,1);assert.equal(h.store.state.subscriptions.length,0);
});

test('stale scan cannot commit after unsubscribe/recreation',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();const entered=deferred(),release=deferred(),snapshot=h.source.snapshot;
 h.source.snapshot=async(...args)=>{entered.resolve();await release.promise;return snapshot(...args);};h.rows([record('one','1')]);h.advance(60000);
 const tick=h.engine.tick();await entered.promise;await h.engine.unsubscribe(h.params());await h.engine.subscribe(h.params());release.resolve();await tick;
 assert.equal(h.deliveries.length,0);assert.equal(h.store.state.subscriptions[0].baselinePending,true);
});

test('catalog access denial stops the next callback and old authorization cannot undo it',async t=>{
 const entered=deferred(),release=deferred();let denied=false,sends=0;
 const h=setup(t,{post:async(_u,_h,body)=>{if(JSON.parse(body).type==='verification')return{ok:true,status:200,body};sends++;entered.resolve();await release.promise;return{ok:true,status:200,body:'{}'};}});
 h.source.authorize=async()=>{if(denied)throw new EventError(-32012,'PRIVATE_SOURCE_ERROR');};
 await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('one','1'),record('two','2')]);h.advance(60000);
 const tick=h.engine.tick();await entered.promise;denied=true;assert.deepEqual((await h.engine.list()).events,[]);release.resolve();await tick;assert.equal(sends,1);
 assert.ok(!JSON.stringify(h.engine.status()).includes('PRIVATE_SOURCE_ERROR'));
});

test('late authorization or verification cannot revive a denied access epoch',async t=>{
 const h=setup(t);const entered=deferred(),release=deferred();let calls=0;
 h.source.authorize=async()=>{if(++calls===1){entered.resolve();await release.promise;}else throw new EventError(-32012,'denied');};
 const pending=h.engine.subscribe(h.params());await entered.promise;await h.engine.list();release.resolve();await assert.rejects(pending,{data:{reason:'access_changed'}});
 assert.equal(h.store.state.subscriptions.length,0);
});

for(const status of [401,410])test(`old in-flight ${status} cannot invalidate a verified refresh`,async t=>{
 const entered=deferred(),release=deferred();let first=true;const headers=[];
 const h=setup(t,{post:async(_u,h,body)=>{if(JSON.parse(body).type==='verification')return{ok:true,status:200,body};headers.push(h);if(first){first=false;entered.resolve();await release.promise;return{ok:false,status,body:'{}'};}return{ok:true,status:200,body:'{}'};}});
 await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('one','1')]);h.advance(60000);
 const tick=h.engine.tick();await entered.promise;await h.engine.subscribe(h.params('created','alpha',SECRET2));release.resolve();await tick;
 assert.equal(h.store.state.subscriptions[0].blocked,false);assert.equal(h.store.state.subscriptions[0].pending.length,1);
 await h.engine.tick();assert.equal(h.store.state.subscriptions[0].pending.length,0);assert.equal(headers[1]['webhook-signature'].split(' ').length,2);
});

for(const status of [410,413,400])test(`permanent callback ${status} becomes blocked/dead without retry`,async t=>{
 let calls=0;const h=setup(t,{post:async(_u,_h,body)=>{if(JSON.parse(body).type==='verification')return{ok:true,status:200,body};calls++;return{ok:false,status,body:'{}'};}});
 await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('one','1')]);h.advance(60000);await h.engine.tick();h.advance(60000);await h.engine.tick();assert.equal(calls,1);
 assert.ok(h.store.state.subscriptions[0].blocked || h.engine.status().sources[0].dead_letters===1);
});

test('burst work is capped and remaining durable events drain on later wakes',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();h.rows(Array.from({length:45},(_,i)=>record('r'+i,String(i))));h.advance(60000);await h.engine.tick();assert.equal(h.deliveries.length,20);
 h.restart();await h.engine.tick();assert.equal(h.deliveries.length,40);await h.engine.tick();assert.equal(h.deliveries.length,45);
});

test('storage uncertainty fails closed after a committed rename and restart retains the outbox',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('one','1')]);h.advance(60000);
 const save=h.store.save.bind(h.store);let commits=0;h.store.save=()=>{save();if(++commits===3)throw new Error('private filesystem details');};
 await assert.rejects(h.engine.tick(),{data:{reason:'storage_uncertain_restart_required'}});assert.equal(h.deliveries.length,0);
 await assert.rejects(h.engine.tick(),{data:{reason:'storage_uncertain_restart_required'}});h.restart();await h.engine.tick();assert.equal(h.deliveries.length,1);
});

test('private storage permissions and malformed saved outboxes fail closed',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();
 assert.equal(lstatSync(h.directory).mode&0o777,0o700);assert.equal(lstatSync(join(h.directory,'state.json')).mode&0o777,0o600);
 const data=JSON.parse(readFileSync(join(h.directory,'state.json'),'utf8'));data.subscriptions[0].records['bad id']='not-a-version';writeFileSync(join(h.directory,'state.json'),JSON.stringify(data));
 assert.throws(()=>h.restart());
});

test('ended session purges secrets/outbox and cannot be extended by restart or refresh',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());h.engine.endSession();h.restart();assert.deepEqual(await h.engine.list(),{events:[]});
 await assert.rejects(h.engine.subscribe(h.params()),{data:{reason:'session_ended'}});assert.deepEqual(await h.engine.unsubscribe(h.params()),{});
 const saved=readFileSync(join(h.directory,'state.json'),'utf8');assert.ok(!saved.includes(SECRET));assert.equal(h.engine.status().enabled,false);
});

test('deadline invalidates pending verification before any credential commit',async t=>{
 const entered=deferred(),release=deferred();const h=setup(t,{post:async(_u,_h,body)=>{entered.resolve();await release.promise;return{ok:true,status:200,body};}});
 const pending=h.engine.subscribe(h.params());await entered.promise;h.advance(7200000);h.engine.status();release.resolve();await assert.rejects(pending,{data:{reason:'session_ended'}});assert.equal(h.store.state.subscriptions.length,0);
});

test('source deadline bounds a hung scan while lifecycle operations remain available',async t=>{
 const h=setup(t,{sourceTimeoutMs:15});await h.engine.subscribe(h.params());h.source.snapshot=()=>new Promise(()=>{});
 const tick=h.engine.tick();await h.engine.unsubscribe(h.params());await tick;assert.equal(h.store.state.subscriptions.length,0);
});

test('status omits callback, secret, private IDs, content and version values',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());h.rows([record('private-record-identifier','private-content')]);await h.engine.tick();
 const status=JSON.stringify(h.engine.status());for(const privateValue of [SECRET,'receiver.example','private-record-identifier','private-content',record('a','private-content').version])assert.ok(!status.includes(privateValue));
});

test('callback, scope, cursor, TTL and event guards reject before source or transport work',async t=>{
 const h=setup(t);let reads=0;h.source.authorize=async()=>{reads++;};
 for(const params of [{...h.params(),name:'messages.message.created'},h.params('created','unapproved'),{...h.params(),cursor:'old'},{...h.params(),ttlMs:0},{...h.params(),delivery:{...h.params().delivery,url:'http://localhost'}}])await assert.rejects(h.engine.subscribe(params));
 assert.equal(reads,0);assert.equal(h.store.state.subscriptions.length,0);
});

test('trusted authorization deferral preserves access, subscriptions, outbox and scan timing',async t=>{
 let fail=true,sends=0;const h=setup(t,{post:async(_u,_h,body)=>{if(JSON.parse(body).type==='verification')return{ok:true,status:200,body};sends++;return{ok:!fail,status:fail?503:200,body:'{}'};}});
 await h.engine.subscribe(h.params());await h.engine.subscribe({...h.params(),delivery:{...h.params().delivery,url:'https://second.example.test'}});
 await h.engine.tick();h.rows([record('one','v1')]);h.advance(60000);await h.engine.tick();
 assert.ok(h.store.state.subscriptions.every(s=>s.pending.length===1));
 const before=structuredClone(h.store.state),authorize=h.source.authorize;
 h.source.authorize=async()=>{throw new SourceDeferredError();};
 h.advance(60000);await h.engine.tick();
 assert.deepEqual(h.store.state,before,'trusted authorization deferral must not change access, subscriptions, outbox or scan metadata');
 h.source.authorize=authorize;fail=false;h.advance(60000);await h.engine.tick();
 assert.equal(sends,4,'two deferred retries are not sent, then both pending events succeed once');assert.ok(h.store.state.subscriptions.every(s=>s.pending.length===0),'normal delivery resumes after the deferral clears');
});
test('trusted snapshot deferral preserves checkpoints and pending data without pretending success',async t=>{
 let fail=true,sends=0;const h=setup(t,{post:async(_u,_h,body)=>{if(JSON.parse(body).type==='verification')return{ok:true,status:200,body};sends++;return{ok:!fail,status:fail?503:200,body:'{}'};}});
 await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('one','v1')]);h.advance(60000);await h.engine.tick();
 const before=structuredClone(h.store.state),snapshot=h.source.snapshot;
 h.source.snapshot=async()=>{throw new SourceDeferredError();};
 h.advance(60000);await h.engine.tick();
 assert.deepEqual(h.store.state,before,'trusted snapshot deferral must preserve exact checkpoint, last-success and pending state');
 h.source.snapshot=snapshot;fail=false;h.advance(60000);await h.engine.tick();
 assert.equal(sends,2,'the deferred tick sends nothing, then the retained pending event succeeds once');assert.equal(h.store.state.subscriptions[0].pending.length,0);
});
test('trusted deferral cannot enroll or grant access; active renewal only extends the callback lease',async t=>{
 assert.equal(isSourceDeferred(new SourceDeferredError()),true);
 assert.equal(isSourceDeferred(new EventError(-32015,'source_busy')),false);
 assert.equal(isSourceDeferred({code:-32015,data:{reason:'source_busy'}}),false);
 let challenges=0;const h=setup(t,{post:async(_u,_h,body)=>{if(JSON.parse(body).type==='verification')challenges++;return{ok:true,status:200,body};}});
 const authorize=h.source.authorize;
 h.source.authorize=async()=>{throw new SourceDeferredError();};
 await assert.rejects(h.engine.subscribe(h.params()),{data:{reason:'source_busy'}});
 await assert.rejects(h.engine.subscribe(h.params('created','beta')),{data:{reason:'source_busy'}});
 await assert.rejects(h.engine.list(),{data:{reason:'source_busy'}});
 assert.equal(h.store.state.subscriptions.length,0);assert.deepEqual(h.store.state.access,{});assert.equal(challenges,0);
 h.source.authorize=authorize;await h.engine.subscribe(h.params());await h.engine.tick();
 const before=structuredClone(h.store.state.subscriptions[0]);
 h.source.authorize=async()=>{throw new SourceDeferredError();};
 h.advance(3600000);
 await h.engine.subscribe(h.params());
 const renewed=h.store.state.subscriptions[0];
 assert.deepEqual({...renewed,expires:before.expires,configRevision:before.configRevision},before);
 assert.equal(challenges,2,'active renewal verifies callback ownership without consulting the reader');
 h.source.authorize=async()=>{throw new EventError(-32015,'source_busy');};
 h.advance(60000);await h.engine.tick();
 const failed=h.store.state.subscriptions[0];
 assert.ok(failed.failures>0);assert.equal(failed.warning,'interrupted_scan_review_required');
 assert.ok(h.engine.status().sources[0].access.includes('unavailable'),'a plain source_busy string is not trusted scheduling');
});

test('reader outage near renewal retains generation, checkpoint and outbox and resumes future delivery',async t=>{
 let failDelivery=true;const delivered=[];
 const h=setup(t,{maxTtlMs:300000,sessionMs:null,post:async(_u,_h,body)=>{
  const event=JSON.parse(body);if(event.type==='verification')return{ok:true,status:200,body};
  if(!failDelivery)delivered.push(event);return{ok:!failDelivery,status:failDelivery?503:200,body:'{}'};
 }});
 await h.engine.subscribe(h.params());await h.engine.tick();
 h.rows([record('pending','v1')]);h.advance(60000);await h.engine.tick();
 const authorize=h.source.authorize,snapshot=h.source.snapshot;let reads=0;
 h.source.snapshot=async(...args)=>{reads++;return snapshot(...args);};
 h.source.authorize=async()=>{throw new EventError(-32015,'reader_unavailable');};
 h.advance(180000);await h.engine.tick();
 const before=structuredClone(h.store.state.subscriptions[0]),access=structuredClone(h.store.state.access);
 await h.engine.subscribe(h.params('created','alpha',SECRET2));
 const renewed=h.store.state.subscriptions[0];
 assert.equal(renewed.generation,before.generation);assert.deepEqual(renewed.checkpoint,before.checkpoint);
 assert.deepEqual(renewed.records,before.records);assert.deepEqual(renewed.pending,before.pending);
 assert.equal(renewed.previousSecret,SECRET);assert.equal(renewed.secret,SECRET2);
 assert.equal(renewed.expires,h.now()+300000);assert.equal(renewed.baselinePending,false);
 assert.deepEqual(h.store.state.access,access);assert.equal(renewed.failures,before.failures);
 h.advance(120000);await h.engine.tick();assert.equal(reads,0);assert.equal(delivered.length,0);
 h.source.authorize=authorize;failDelivery=false;h.rows([record('pending','v1'),record('future','v2')]);
 h.advance(120000);await h.engine.tick();
 assert.equal(h.store.state.subscriptions[0].generation,before.generation);
 assert.deepEqual(delivered.map(e=>e.data.record_id).sort(),['future','pending']);
 assert.equal(h.store.state.subscriptions[0].pending.length,0);
 h.restart();assert.equal(h.store.state.subscriptions[0].generation,before.generation);
});

test('active renewal cannot cross expiry or resurrect expired enrollment',async t=>{
 const entered=deferred(),release=deferred();let challenge=0;
 const h=setup(t,{maxTtlMs:60000,sessionMs:null,post:async(_u,_h,body)=>{
  if(++challenge===2){entered.resolve();await release.promise;}return{ok:true,status:200,body};
 }});
 await h.engine.subscribe(h.params());const generation=h.store.state.subscriptions[0].generation;
 h.advance(59000);const renewal=h.engine.subscribe(h.params());await entered.promise;
 h.advance(1000);release.resolve();await assert.rejects(renewal,{data:{reason:'subscription_expired'}});
 assert.equal(h.store.state.subscriptions[0].generation,generation);
 h.source.authorize=async()=>{throw new EventError(-32015,'reader_unavailable');};
 await assert.rejects(h.engine.subscribe(h.params()),e=>e.data?.reason==='source_unavailable');
 assert.equal(challenge,2);
});

test('expiry between renewal commit clock checks cannot create an unauthorized generation',async t=>{
 let challenges=0,clockReads=0;
 const h=setup(t,{maxTtlMs:60000,sessionMs:null,post:async(_u,_h,body)=>{
  if(++challenges===2){
   const expires=h.store.state.subscriptions[0].expires;
   h.engine.now=()=>++clockReads===1?expires-1:expires;
  }
  return{ok:true,status:200,body};
 }});
 await h.engine.subscribe(h.params());await h.engine.tick();
 const before=structuredClone(h.store.state);
 let authorizationCalls=0;h.source.authorize=async()=>{authorizationCalls++;throw new EventError(-32015,'reader_unavailable');};
 await assert.rejects(h.engine.subscribe(h.params()),{data:{reason:'subscription_expired'}});
 assert.deepEqual(h.store.state,before,'rejected renewal preserves the original generation and observation state');
 assert.equal(authorizationCalls,0);
});

test('renewal preserves blocked revocation and rejects concurrent authorization changes or unsubscribe',async t=>{
 const entered=deferred(),release=deferred();let challenge=0;
 const h=setup(t,{post:async(_u,_h,body)=>{if(++challenge===2){entered.resolve();await release.promise;}return{ok:true,status:200,body};}});
 await h.engine.subscribe(h.params());
 const renewal=h.engine.subscribe(h.params());await entered.promise;
 h.source.authorize=async()=>{throw new EventError(-32012,'scope_revoked');};
 await h.engine.list();release.resolve();await assert.rejects(renewal,{data:{reason:'access_changed'}});
 const blocked=structuredClone(h.store.state.subscriptions[0]);
 await assert.rejects(h.engine.subscribe(h.params()),e=>e.data?.reason==='access_denied');
 assert.equal(h.store.state.subscriptions[0].blocked,true);assert.equal(h.store.state.subscriptions[0].generation,blocked.generation);
 assert.deepEqual(h.store.state.subscriptions[0].pending,blocked.pending);assert.equal(challenge,2);
});

test('unsubscribe and transient access changes cancel in-flight active renewals',async t=>{
 for(const action of ['unsubscribe','unavailable']){
  const entered=deferred(),release=deferred();let challenges=0;
  const h=setup(t,{post:async(_u,_h,body)=>{if(++challenges===2){entered.resolve();await release.promise;}return{ok:true,status:200,body};}});
  await h.engine.subscribe(h.params());const renewal=h.engine.subscribe(h.params());await entered.promise;
  if(action==='unsubscribe')await h.engine.unsubscribe(h.params());
  else{h.source.authorize=async()=>{throw new EventError(-32015,'reader_unavailable');};await assert.rejects(h.engine.list());}
  release.resolve();await assert.rejects(renewal,{data:{reason:action==='unsubscribe'?'subscription_cancelled':'access_changed'}});
 }
});

test('failed callback verification cannot extend an active lease during reader unavailability',async t=>{
 let fail=false;const h=setup(t,{post:async(_u,_h,body)=>({ok:!fail,status:fail?503:200,body})});
 await h.engine.subscribe(h.params());const before=structuredClone(h.store.state);
 fail=true;h.source.authorize=async()=>{throw new EventError(-32015,'reader_unavailable');};
 await assert.rejects(h.engine.subscribe(h.params()));assert.deepEqual(h.store.state,before);
});

test('callback-gone recovery requires fresh source authorization and retains its generation and outbox',async t=>{
 let gone=true,failAuth=false,checks=0;const delivered=[];
 const h=setup(t,{post:async(_u,_h,body)=>{
  const event=JSON.parse(body);if(event.type==='verification')return{ok:true,status:200,body};
  if(!gone)delivered.push(event);return{ok:!gone,status:gone?410:200};
 }});
 h.source.authorize=async()=>{checks++;if(failAuth)throw new EventError(-32015,'reader_unavailable');};
 await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('retained','v1')]);h.advance(60000);await h.engine.tick();
 const before=structuredClone(h.store.state.subscriptions[0]);assert.equal(before.blocked,true);
 failAuth=true;await assert.rejects(h.engine.subscribe(h.params()),e=>e.data?.reason==='source_unavailable');
 assert.equal(h.store.state.subscriptions[0].blocked,true);assert.deepEqual(h.store.state.subscriptions[0].pending,before.pending);
 failAuth=false;gone=false;const checked=checks;await h.engine.subscribe(h.params());
 const recovered=h.store.state.subscriptions[0];assert.equal(checks,checked+1);assert.equal(recovered.blocked,false);
 assert.equal(recovered.generation,before.generation);assert.deepEqual(recovered.checkpoint,before.checkpoint);assert.deepEqual(recovered.pending,before.pending);
 h.advance(3600000);await h.engine.tick();assert.equal(delivered.length,1);assert.equal(delivered[0].eventId,before.pending[0].event.eventId);
});

test('a pin-blocked source pauses with a recorded transient reason and recovers on the short schedule',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());h.rows([record('old','v0')]);await h.engine.tick();
 const snapshot=h.source.snapshot;
 h.source.snapshot=async()=>{throw new EventError(-32015,'deployment_pin_mismatch');};
 h.advance(60000);await h.engine.tick();
 const paused=h.store.state.subscriptions[0];
 assert.equal(paused.lastFailure.reason,'deployment_pin_mismatch');
 assert.ok(paused.failures>0);
 assert.equal(paused.readRetryAt-h.now(),60000);
 h.source.snapshot=snapshot;h.advance(60000);h.rows([record('new','v1')]);await h.engine.tick();
 assert.equal(h.store.state.subscriptions[0].failures,0);
 assert.equal(h.deliveries.length,1);
});

test('pin-blocked authorization persists a short pause through restart without advancing the baseline',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());h.rows([record('old','v0')]);await h.engine.tick();
 const before=structuredClone(h.store.state.subscriptions[0]);
 const blocked={...h.source,async authorize(){throw new EventError(-32015,'deployment_pin_mismatch');},
   async snapshot(){assert.fail('unexpected read');}};
 h.engine.sources.set(h.source.id,blocked);
 h.rows([record('new','v1')]);h.advance(60000);await h.engine.tick();
 h.restart(); // Simulate repaired pins with the original, unblocked source.
 const paused=h.store.state.subscriptions[0];
 assert.equal(paused.lastFailure.stage,'authorization');
 assert.equal(paused.lastFailure.reason,'deployment_pin_mismatch');
 assert.equal(paused.readRetryAt-h.now(),60000);
 assert.deepEqual(paused.records,before.records);
 assert.deepEqual(paused.checkpoint,before.checkpoint);
 h.advance(59999);await h.engine.tick();assert.equal(h.deliveries.length,0);
 h.advance(1);await h.engine.tick();
 assert.equal(h.store.state.subscriptions[0].failures,0);
 assert.equal(h.deliveries.length,1);
});
