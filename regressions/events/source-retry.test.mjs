import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,writeFileSync,existsSync,chmodSync,symlinkSync,unlinkSync} from 'node:fs';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {setup,record,deferred} from './helpers.mjs';
import {EventError} from '../../src/events-mcp/webhook.mjs';
import {fixtureProfile} from './helpers.mjs';
const {scanRetryDelay}=fixtureProfile.diagnostics;
import {digest} from '../../src/events-mcp/hash.mjs';
import {SourceRetryControl,failureFingerprint,submitRetry,RETRY_REQUEST,RETRY_JOURNAL} from '../../src/events-mcp/source-retry.mjs';

import {op,request,fixture,perform} from './retry-fixture.mjs';
test('manual retry bypasses one failed scan deadline without resetting state and succeeds only on durable commit',async t=>{
 const {h,before,scans}=await fixture(t);assert.equal(before.readRetryAt-h.now(),1800000);
 const {receipt}=await perform(h,request(h));assert.equal(receipt.state,'committed');assert.equal(scans(),1);
 const sub=h.store.state.subscriptions[0];assert.equal(sub.failures,0);assert.equal(sub.readRetryAt,undefined);assert.equal(sub.generation,before.generation);assert.deepEqual(sub.records,before.records);assert.deepEqual(sub.pending,before.pending);assert.equal(sub.sequence,before.sequence);assert.equal(sub.lastSuccessfulScanAt,new Date(h.now()).toISOString());
 assert.deepEqual(JSON.parse(readFileSync(join(h.directory,'state.json'))).subscriptions[0],sub);assert.ok(!existsSync(join(h.directory,RETRY_REQUEST)));
});
test('repeated and concurrent request processing makes one attempt and conflicting operation reuse is rejected',async t=>{
 const {h,scans}=await fixture(t);const r=request(h),c=new SourceRetryControl(h.engine);submitRetry(h.directory,r,h.now());
 assert.equal(submitRetry(h.directory,r,h.now()).duplicate,true);
 const results=await Promise.all([c.process(),c.process(),c.process()]);assert.ok(results.every(x=>x.state==='committed'));assert.equal(scans(),1);
 assert.equal(submitRetry(h.directory,r,h.now()).state,'committed');assert.equal((await c.process()),undefined);assert.equal(scans(),1);
 assert.throws(()=>submitRetry(h.directory,{...r,scope:'beta'},h.now()),{data:{reason:'source_retry_operation_conflict'}});
});
test('automatic tick and a second manual request share the source job and never scan concurrently',async t=>{
 const {h}=await fixture(t),entered=deferred(),release=deferred();const original=h.source.snapshot;let active=0,max=0;
 h.source.snapshot=async(...a)=>{active++;max=Math.max(max,active);entered.resolve();await release.promise;const r=await original(...a);active--;return r;};
 const r=request(h),c=new SourceRetryControl(h.engine);submitRetry(h.directory,r,h.now());const manual=c.process();await entered.promise;
 const automatic=h.engine.tick();await assert.rejects(h.engine.retrySource({...r,operation_id:op(2)},()=>assert.fail('busy intent')), {data:{reason:'source_retry_busy'}});
 release.resolve();await Promise.all([manual,automatic]);assert.equal(max,1);
});
for(const kind of ['stale_failure','scope_mismatch','denied','blocked','subscription_expired','request_expired','quiesced','not_failed'])test('manual retry rejects '+kind+' without authorization or a source read',async t=>{
 const {h,scans,auth}=await fixture(t);let r=request(h);const sub=h.store.state.subscriptions[0];
 if(kind==='stale_failure')r.failure_fingerprint='f'.repeat(64);
 if(kind==='scope_mismatch')r.scope='unapproved';
 if(kind==='denied')h.store.state.access[digest(['synthetic','alpha'])].status='denied';
 if(kind==='blocked')sub.blocked=true;
 if(kind==='subscription_expired')sub.expires=h.now();
 if(kind==='quiesced')h.engine.quiesceScans();
 if(kind==='not_failed'){sub.failures=0;delete sub.readRetryAt;}
 const before=structuredClone(sub);const c=new SourceRetryControl(h.engine);submitRetry(h.directory,r,h.now());if(kind==='request_expired')h.advance(300000);
 const receipt=await c.process();assert.equal(receipt.state,'rejected');assert.equal(scans(),0);assert.equal(auth(),0);
 // Expired subscriptions are pruned by the existing writer path, never revived.
 if(kind!=='subscription_expired')assert.deepEqual(h.store.state.subscriptions[0],before);
});
test('a failed manual retry retains the normal automatic failure count and delay algorithm',async t=>{
 const {h,before}=await fixture(t);h.source.snapshot=async()=>{throw new EventError(-32015,'account_disconnected');};
 const r=request(h),{receipt,control}=await perform(h,r);assert.equal(receipt.state,'failed');
 const sub=h.store.state.subscriptions[0];assert.equal(sub.failures,2);assert.equal(sub.readRetryAt-h.now(),scanRetryDelay(sub.lastFailure,2));assert.deepEqual(sub.records,before.records);assert.deepEqual(sub.checkpoint,before.checkpoint);assert.deepEqual(sub.pending,before.pending);
 const oldDeadline=sub.readRetryAt;assert.equal((await perform(h,{...r,operation_id:op(2)},control)).receipt.reason,'source_retry_duplicate_failure');assert.equal(sub.readRetryAt,oldDeadline);
 await h.engine.tick();assert.equal(h.store.state.subscriptions[0].readRetryAt,oldDeadline);
});
test('successful authorization alone cannot mark a failed, deferred or uncommitted scan successful',async t=>{
 const {h,before}=await fixture(t);h.source.snapshot=async()=>({complete:false});
 const {receipt}=await perform(h,request(h));assert.equal(receipt.state,'failed');assert.equal(h.store.state.subscriptions[0].lastSuccessfulScanAt,before.lastSuccessfulScanAt);
});
test('expiry during authorization leaves the failed snapshot deadline untouched and performs no scan',async t=>{
 const {h,before,scans}=await fixture(t);h.source.authorize=async()=>h.advance(300000);
 const {receipt}=await perform(h,request(h));assert.equal(receipt.state,'not_committed');assert.equal(scans(),0);assert.equal(h.store.state.subscriptions[0].readRetryAt,before.readRetryAt);assert.equal(h.store.state.subscriptions[0].failures,before.failures);
});
test('expiry or quiescence after snapshot completion prevents a committed-success receipt',async t=>{
 for(const kind of ['expiry','quiesce']){
  const {h,before}=await fixture(t),snapshot=h.source.snapshot;
  h.source.snapshot=async(...a)=>{const r=await snapshot(...a);if(kind==='expiry')h.advance(300000);else h.engine.quiesceScans();return r;};
  const {receipt}=await perform(h,request(h));assert.notEqual(receipt.state,'committed');assert.equal(h.store.state.subscriptions[0].lastSuccessfulScanAt,before.lastSuccessfulScanAt);assert.deepEqual(h.store.state.subscriptions[0].records,before.records);
 }
});
test('lost completion receipt across restart stays unknown and never executes the intent again',async t=>{
 const {h,scans}=await fixture(t),r=request(h),c=new SourceRetryControl(h.engine),commit=c.commit.bind(c);let commits=0;
 c.commit=data=>{if(++commits===2){c.available=false;throw Error('fabricated commit interruption');}return commit(data);};
 submitRetry(h.directory,r,h.now());assert.equal((await c.process()).state,'unknown');assert.equal(scans(),1);assert.equal(JSON.parse(readFileSync(join(h.directory,RETRY_JOURNAL))).entries[0].state,'started');
 h.restart();const reopened=new SourceRetryControl(h.engine);assert.equal(reopened.receipt(r.operation_id).state,'unknown');await reopened.process();assert.equal(scans(),1);assert.equal(submitRetry(h.directory,r,h.now()).state,'unknown');
});
test('manual control storage corruption and unsafe request files cannot stop automatic recovery',async t=>{
 const {h,scans}=await fixture(t);writeFileSync(join(h.directory,RETRY_JOURNAL),'{}',{mode:0o600});const c=new SourceRetryControl(h.engine);assert.equal(c.available,false);assert.equal(await c.process(),undefined);
 h.advance(1800000);await h.engine.tick();assert.equal(scans(),1);assert.equal(h.store.state.subscriptions[0].failures,0);
 unlinkSync(join(h.directory,RETRY_JOURNAL));
 const target=join(h.directory,'fabricated-request.json');writeFileSync(target,JSON.stringify(request(h)),{mode:0o600});symlinkSync(target,join(h.directory,RETRY_REQUEST));
 assert.throws(()=>submitRetry(h.directory,request(h),h.now()),e=>e.code==='ELOOP'||e.data?.reason==='source_retry_unsafe_file');unlinkSync(join(h.directory,RETRY_REQUEST));
 writeFileSync(join(h.directory,RETRY_REQUEST),JSON.stringify(request(h)),{mode:0o600});chmodSync(join(h.directory,RETRY_REQUEST),0o644);assert.throws(()=>submitRetry(h.directory,request(h),h.now()),{data:{reason:'source_retry_unsafe_file'}});
});
test('a fresh authorization denial never enters snapshot and retains ordinary revocation protection',async t=>{
 const {h,scans}=await fixture(t);h.source.authorize=async()=>{throw new EventError(-32012,'scope_forbidden');};
 const {receipt}=await perform(h,request(h));assert.notEqual(receipt.state,'committed');assert.equal(scans(),0);assert.equal(h.store.state.subscriptions[0].blocked,true);assert.equal(h.store.state.access[digest(['synthetic','alpha'])].status,'denied');
});
test('unrelated source scope and pending outbox are untouched by the one-scope retry',async t=>{
 const {h}=await fixture(t);await h.engine.subscribe(h.params('created','beta'));await h.engine.tick();const beta=structuredClone(h.store.state.subscriptions.find(s=>s.scope==='beta'));
 await perform(h,request(h));assert.deepEqual(h.store.state.subscriptions.find(s=>s.scope==='beta'),beta);
});
test('storage uncertainty after checkpoint publication returns unknown rather than claimed success',async t=>{
 const {h}=await fixture(t);const save=h.store.save.bind(h.store);let commit=0;
 h.store.save=()=>{save();if(++commit===3)throw Error('fabricated post-rename error');};
 const {receipt}=await perform(h,request(h));assert.equal(receipt.state,'unknown');assert.equal(receipt.reason,'source_retry_storage_uncertain');assert.equal(h.engine.storageFault,true);
});
test('real process kill after durable intent remains unknown on restart without a second scan',async t=>{
 const {h,before,scans}=await fixture(t),r=request(h);submitRetry(h.directory,r,h.now());h.store.close();
 const child=spawn(process.execPath,[fileURLToPath(new URL('./source-retry-crash-fixture.mjs',import.meta.url)),h.directory,String(h.now())],{env:{PATH:process.env.PATH},stdio:['ignore','ignore','pipe','ipc']});let exited=false;
 t.after(()=>{if(!exited)child.kill('SIGKILL');});
 const entered=await new Promise((resolve,reject)=>{const timer=setTimeout(()=>reject(Error('fabricated crash fixture timeout')),10000);child.once('message',m=>{clearTimeout(timer);resolve(m);});child.once('error',reject);child.once('exit',code=>{exited=true;if(code!==null)reject(Error('fixture exited '+code));});});
 assert.equal(entered,'snapshot_entered');const exit=once(child,'exit');child.kill('SIGKILL');await exit;exited=true;
 h.restart();const c=new SourceRetryControl(h.engine);assert.equal(c.receipt(r.operation_id).state,'unknown');await c.process();await h.engine.tick();assert.equal(scans(),0);assert.equal(h.store.state.subscriptions[0].readRetryAt,before.readRetryAt);assert.equal(h.store.state.subscriptions[0].generation,before.generation);
});
