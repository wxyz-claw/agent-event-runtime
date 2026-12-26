import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,writeFileSync,mkdirSync,statSync} from 'node:fs';
import {join} from 'node:path';
import {spawnSync} from 'node:child_process';
import {randomUUID} from 'node:crypto';
import {setup,record} from './helpers.mjs';
import {HISTORY_LIMIT,HISTORY_TTL} from '../../src/events-mcp/operational-history.mjs';
import {EventError} from '../../src/events-mcp/webhook.mjs';
import {EventEngine} from '../../src/events-mcp/engine.mjs';

const kinds=h=>h.engine.status().operational_history.entries.map(e=>e.kind);
test('ack and lifecycle evidence survives generation expiry and restart without granting old reads',async t=>{
 const h=setup(t,{sessionMs:null});await h.engine.subscribe(h.params());await h.engine.tick();
 h.rows([record('private-record','v1')]);h.advance(60000);await h.engine.tick();
 const old=structuredClone(h.store.state.subscriptions[0]);
 assert.ok(kinds(h).includes('quiet_baseline_committed'));
 assert.ok(kinds(h).includes('callback_http_acknowledged'));
 await h.engine.subscribe(h.params());assert.ok(kinds(h).includes('subscription_renewed'));
 h.advance(7200001);h.restart();
 assert.ok(kinds(h).includes('subscription_expired'));
 assert.ok(kinds(h).includes('callback_http_acknowledged'));
 assert.equal(h.engine.status().sources[0].subscription_state,'no_active_subscription');
 // active() is the shared old-generation read gate; history has no receipt API.
 assert.equal(h.engine.active(old.id,old.generation),undefined);
 assert.equal(h.engine.status().operational_history.agent_handling,'unknown');
 assert.equal(statSync(join(h.directory,'operational-history.json')).mode&0o777,0o600);
});

test('pause, backoff, recovery, pending, dead and gone callback outcomes are fixed metadata',async t=>{
 let response={ok:false,status:503};
 const h=setup(t,{post:async(_url,_headers,body)=>JSON.parse(body).type==='verification'?{ok:true,status:200,body}:response});
 await h.engine.subscribe(h.params());await h.engine.tick();
 const snapshot=h.source.snapshot;
 h.source.snapshot=async()=>{throw new Error('PRIVATE RAW ERROR');};h.advance(60000);await h.engine.tick();
 assert.ok(kinds(h).includes('source_paused'));
 assert.ok(h.engine.status().sources[0].diagnostics.failed_scopes);
 h.source.snapshot=snapshot;h.rows([record('PRIVATE_RECORD','v1')]);h.advance(1800000);await h.engine.tick();
 assert.ok(kinds(h).includes('source_recovered'));assert.ok(kinds(h).includes('callback_pending'));
 response={ok:false,status:400};h.advance(60000);await h.engine.tick();assert.ok(kinds(h).includes('callback_dead'));
 h.rows([record('PRIVATE_RECORD','v1'),record('PRIVATE_OTHER','v2')]);response={ok:false,status:410};h.advance(60000);await h.engine.tick();
 assert.ok(kinds(h).includes('callback_gone'));
 await h.engine.subscribe(h.params());response={ok:false,status:503};h.advance(60000);await h.engine.tick();
 assert.equal(kinds(h).at(-1),'callback_pending');
 response={ok:false,status:410};h.advance(120000);await h.engine.tick();
 assert.equal(kinds(h).at(-1),'callback_gone');
 const raw=readFileSync(join(h.directory,'operational-history.json'),'utf8');
 for(const marker of ['PRIVATE','receiver.example',h.params().delivery.secret,'alpha'])assert.ok(!raw.includes(marker));
});

test('history is count/time bounded and stale fixed temp files never block it',async t=>{
 const h=setup(t,{sessionMs:null});
 writeFileSync(join(h.directory,'operational-history.json.tmp'),'abandoned',{mode:0o600});
 const crashed=spawnSync(process.execPath,['--input-type=module','-e',"import {writeFileSync} from 'node:fs';writeFileSync(process.argv[1],'{partial',{mode:0o600});process.kill(process.pid,'SIGKILL');",join(h.directory,'operational-history.json.'+randomUUID()+'.tmp')]);
 assert.equal(crashed.signal,'SIGKILL');h.restart();
 await h.engine.subscribe(h.params());
 const entry=h.engine.history.entries[0];
 h.engine.history.commit(Array.from({length:HISTORY_LIMIT},()=>({...entry})));
 await h.engine.subscribe(h.params());
 assert.equal(h.engine.history.entries.length,HISTORY_LIMIT);
 h.restart();assert.equal(h.engine.history.entries.length,HISTORY_LIMIT);
 h.advance(HISTORY_TTL+1);await h.engine.tick();
 assert.equal(h.engine.history.entries.length,1); // expiry recorded; older entries pruned
 h.advance(HISTORY_TTL+1);h.restart();assert.equal(h.engine.history.entries.length,0);
});

test('diagnostic write/read faults and untrusted sidecar content do not stop event work',async t=>{
 const h=setup(t);mkdirSync(join(h.directory,'operational-history.json'),{mode:0o700});
 await h.engine.subscribe(h.params());await h.engine.tick();
 h.rows([record('new','v1')]);h.advance(60000);await h.engine.tick();
 assert.equal(h.deliveries.length,1);assert.equal(h.engine.status().operational_history.storage,'unavailable');
 h.restart();assert.equal(h.engine.status().operational_history.storage,'unavailable');
 const g=setup(t);writeFileSync(join(g.directory,'operational-history.json'),JSON.stringify({schema:1,entries:[{kind:'PRIVATE'}]}),{mode:0o600});
 g.restart();assert.equal(g.engine.status().operational_history.storage,'unavailable');assert.deepEqual(g.engine.status().operational_history.entries,[]);
});

test('revocation retains diagnosis while current authorization denies generation access',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();
 h.rows([record('private-record','v1')]);h.advance(60000);await h.engine.tick();
 h.source.authorize=async()=>{throw new EventError(-32012,'scope_forbidden');};
 await h.engine.list();assert.ok(kinds(h).includes('source_paused'));
 assert.equal(h.store.state.subscriptions[0].blocked,true);
 assert.ok(kinds(h).includes('callback_http_acknowledged'));
 assert.ok(!JSON.stringify(h.engine.status()).includes('private-record'));
});

test('non-acknowledged pending deletion is never reported as HTTP acknowledgment',async t=>{
 const h=setup(t,{post:async(_url,_headers,body)=>JSON.parse(body).type==='verification'?{ok:true,status:200,body}:{ok:false,status:503}});
 await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('fixture-pending','v1')]);h.advance(60000);await h.engine.tick();
 assert.equal(h.store.state.subscriptions[0].pending.length,1);
 h.store.state.subscriptions[0].pending=[];h.engine.persist();
 assert.ok(!kinds(h).includes('callback_http_acknowledged'));
});

test('expired outbox retained for quiesced drain is not an active subscription',async t=>{
 const h=setup(t,{sessionMs:null,post:async(_url,_headers,body)=>JSON.parse(body).type==='verification'?{ok:true,status:200,body}:{ok:false,status:503}});
 await h.engine.subscribe(h.params());await h.engine.tick();h.rows([record('fixture-pending','v1')]);h.advance(60000);await h.engine.tick();
 h.engine.quiesceScans();h.advance(7200001);await h.engine.tick();
 const status=h.engine.status();assert.equal(status.drain_blocked_by_expired_lease,true);
 assert.equal(status.sources[0].subscription_state,'no_active_subscription');assert.equal(status.sources[0].pending,1);
});

test('non-filesystem engine stores report unavailable diagnostics without breaking migration validation',async t=>{
 const h=setup(t),store={state:structuredClone(h.store.state),save(){}};
 const engine=new EventEngine({store,owner:'fixture-owner',sources:[h.source],now:h.now,sessionMs:7200000,maxTtlMs:7200000,post:async(_url,_headers,body)=>({ok:true,status:200,body})});
 await engine.subscribe(h.params());await engine.tick();
 assert.equal(engine.status().operational_history.storage,'unavailable');assert.equal(store.state.subscriptions.length,1);
});
