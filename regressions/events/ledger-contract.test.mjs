import test from 'node:test';
import assert from 'node:assert/strict';
import fs,{writeFileSync,readFileSync,statSync,readdirSync,unlinkSync,chmodSync} from 'node:fs';
import {syncBuiltinESMExports} from 'node:module';
import {join} from 'node:path';
import {DELIVERY_RECEIPT_TTL} from '../../src/events-mcp/delivered-events.mjs';
import {digest} from '../../src/events-mcp/hash.mjs';
import {ledgerFixture} from './ledger-fixture.mjs';
import {receiptFixture} from './receipt-fixture.mjs';

const operation=n=>'op_'+digest(['fixture-operation',n]);
const attested={classification:'notified',evidence:{kind:'caller_attested_private_notification',reference:'att_'+digest('fixture-reference')}};

test('transport acknowledgement stays unclassified; durable caller evidence and duplicate operations retain their fence',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),before=readFileSync(f.h.store.path,'utf8');
 assert.deepEqual(f.ledger.read({receipts:[receipt]}).dispositions[0].disposition,{classification:'unresolved_gap',reason:'disposition_unrecorded'});
 assert.equal(f.ledger.status().counts.notified,0);assert.equal(f.ledger.status().counts.unresolved_gap,0);assert.equal(f.ledger.status().retained_receipts_without_disposition,1);
 const claim=f.claim(receipt);assert.equal(claim.state,'claimed');assert.equal(claim.disposition.reason,'effect_intent_pending');
 assert.equal(f.ledger.status().retained_receipts_without_disposition,0);assert.deepEqual(f.claim(receipt),claim);
 assert.throws(()=>f.claim(receipt,2),{data:{reason:'disposition_claim_in_progress'}});
 const complete=f.complete(receipt,claim);assert.equal(complete.disposition.classification,'notified');assert.equal(complete.notification_evidence,'caller_attested_not_service_verified');
 assert.deepEqual(f.complete(receipt,claim),complete);assert.deepEqual(f.claim(receipt),complete);
 assert.throws(()=>f.complete(receipt,claim,{classification:'digest_pending'}),{data:{reason:'disposition_completion_conflict'}});
 assert.throws(()=>f.complete(receipt,{...claim,fence:claim.fence+1}),{data:{reason:'disposition_claim_fenced'}});
 assert.deepEqual(f.claim(receipt,2).disposition,{classification:'suppressed',reason:'duplicate_version'});
 assert.equal(f.ledger.read({receipts:[receipt]}).dispositions[0].disposition.classification,'notified');
 assert.equal(readFileSync(f.h.store.path,'utf8'),before);assert.equal(statSync(f.ledger.path).mode&0o777,0o600);
 const raw=readFileSync(f.ledger.path,'utf8');assert.ok(!raw.includes('receiver.example.test'));assert.ok(!raw.includes('whsec_'));
 f.restart();assert.deepEqual(f.claim(receipt),complete);assert.equal(f.h.engine.status().dispositions.counts.notified,1);
});

test('aggregate status counts only currently retained authorized receipts and does not scan sources',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),before=readFileSync(f.h.store.path,'utf8'),callbacks=f.h.deliveries.length;
 f.source.snapshot=()=>{throw Error('status must not scan')};
 assert.equal(f.ledger.status().retained_receipts_without_disposition,1);assert.equal(f.ledger.status().counts.notified,0);
 const access=f.h.store.state.access[digest(['synthetic','alpha'])],sub=f.h.store.state.subscriptions[0];
 access.status='unavailable';assert.equal(f.ledger.status().retained_receipts_without_disposition,0);access.status='authorized';
 sub.generation='other-generation';assert.equal(f.ledger.status().retained_receipts_without_disposition,0);sub.generation=receipt.generation;
 assert.equal(f.ledger.status().retained_receipts_without_disposition,1);assert.equal(f.h.deliveries.length,callbacks);assert.equal(readFileSync(f.h.store.path,'utf8'),before);
 f.h.advance(DELIVERY_RECEIPT_TTL);assert.equal(f.ledger.status().retained_receipts_without_disposition,0);assert.equal(f.ledger.status().counts.notified,0);
 assert.equal(f.ledger.status().counts.unresolved_gap,0);
});

test('classification supports digest and suppression, but cannot attest a notification',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),claim=f.claim(receipt,1,'classify');
 assert.throws(()=>f.complete(receipt,claim),{data:{reason:'disposition_notification_claim_required'}});
 assert.equal(f.complete(receipt,claim,{classification:'digest_pending'}).disposition.classification,'digest_pending');
 f.restart();assert.equal(f.ledger.status().counts.digest_pending,1);
 const next=f.claim(receipt,2,'notify');assert.ok(next.fence>claim.fence);
 f.complete(receipt,next,{classification:'suppressed',reason:'policy_suppressed'});assert.equal(f.ledger.status().counts.suppressed,1);
 const otherReceipt=await f.arrive('v1','record-b'),other=f.claim(otherReceipt,3,'classify');
 f.complete(otherReceipt,other,{classification:'unresolved_gap',reason:'content_unavailable'});
 const invalidReceipt=await f.arrive('v1','record-c'),invalidClaim=f.claim(invalidReceipt,4,'classify');
 for(const disposition of [{classification:'suppressed',reason:'unsupported_label'},{classification:'notified'},
  {classification:'notified',evidence:{kind:'callback_acknowledged',reference:'att_'+digest('bad')}},
  {classification:'notified',evidence:{kind:'caller_attested_private_notification',reference:'https://receiver.example.test/item'}},
  {classification:'digest_pending',body:'fixture text'}])
  assert.throws(()=>f.complete(invalidReceipt,invalidClaim,disposition),{code:-32602});
});

for(const reason of ['content_unavailable','record_unavailable','consumer_interrupted','order_uncertain','effect_outcome_unknown'])test(`unresolved notification ${reason} blocks a same-version effect across restart`,async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),claim=f.claim(receipt),outcome={classification:'unresolved_gap',reason};
 const completed=f.complete(receipt,claim,outcome),retry=f.claim(receipt,2);
 assert.notEqual(retry.state,'claimed');assert.equal(completed.state,'unknown');assert.deepEqual(completed.disposition,outcome);
 assert.deepEqual(f.complete(receipt,claim,outcome),completed);assert.throws(()=>f.complete(receipt,claim,attested),{data:{reason:'disposition_completion_conflict'}});
 assert.equal(f.ledger.status().unknown_notification_effects,1);
 const duplicate={...f.receipts.entries[0],eventId:'evt_'+digest(['fixture duplicate',reason])};f.receipts.retain(duplicate);
 assert.notEqual(f.claim(f.dispositionReceiptBinding(duplicate),3).state,'claimed');
 f.restart();assert.deepEqual(f.complete(receipt,claim,outcome),completed);assert.notEqual(f.claim(receipt,4).state,'claimed');
 f.h.advance(300001);assert.notEqual(f.claim(receipt,5).state,'claimed');
 f.h.advance(-1);assert.throws(()=>f.claim(receipt,6),{data:{reason:'disposition_clock_regressed'}});
 f.h.advance(1);assert.notEqual(f.claim(receipt,6).state,'claimed');
 f.h.advance(DELIVERY_RECEIPT_TTL);assert.equal(f.claim(receipt,7).disposition.reason,'receipt_unavailable');
 f.restart();assert.equal(f.ledger.status().unknown_notification_effects,1);
});

test('legacy completed unresolved notification is upgraded to an unknown tombstone',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),claim=f.claim(receipt),outcome={classification:'unresolved_gap',reason:'effect_outcome_unknown'};
 const completed=f.complete(receipt,claim,outcome),data=JSON.parse(readFileSync(f.ledger.path,'utf8')),original=structuredClone(data.entries[0]);
 data.entries[0].operations[0].state='completed';writeFileSync(f.ledger.path,JSON.stringify(data));f.restart();
 assert.equal(f.ledger.status().storage,'available');assert.equal(f.ledger.status().unknown_notification_effects,1);
 assert.deepEqual(f.complete(receipt,claim,outcome),{...completed,state:'unknown'});
 assert.deepEqual(JSON.parse(readFileSync(f.ledger.path,'utf8')).entries[0],{...original,operations:[{...original.operations[0],state:'unknown'}]});
 assert.notEqual(f.claim(receipt,2).state,'claimed');
});

test('unavailable authorization fails closed and fences an in-flight effect without declaring scope loss',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),key=digest(['synthetic','alpha']),access=f.h.store.state.access[key];
 access.status='unavailable';assert.throws(()=>f.claim(receipt),{data:{reason:'disposition_access_unavailable'}});
 assert.throws(()=>f.ledger.read({receipts:[receipt]}),{code:-32015});assert.equal(f.ledger.data.entries.length,0);
 delete f.h.store.state.access[key];assert.throws(()=>f.claim(receipt),{code:-32015});f.h.store.state.access[key]=access;
 access.status='authorized';const claim=f.claim(receipt);access.status='unavailable';
 assert.throws(()=>f.complete(receipt,claim),{data:{reason:'disposition_access_unavailable'}});
 assert.equal(access.status,'unavailable');assert.equal(f.ledger.status().unknown_notification_effects,1);
 access.status='authorized';assert.notEqual(f.claim(receipt,2).state,'claimed');
 access.status='denied';assert.throws(()=>f.claim(receipt,3),{data:{reason:'disposition_access_denied'}});
});

for(const arrival of ['same_timestamp_different_version','later_timestamp_different_version'])for(const retry of ['claim','complete'])test(`ambiguous receipt ordering ${arrival} fences an existing ${retry}`,async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),claim=f.claim(receipt,1,'notify',300000),original=f.receipts.entries[0];
 if(arrival.startsWith('later'))f.h.advance(1);
 const at=new Date(f.h.now()).toISOString();f.receipts.retain({...original,eventId:'evt_'+digest(['fixture ordering',arrival,retry]),version:digest('alternate version'),observedAt:at,confirmedAt:at});
 if(retry==='claim')assert.equal(f.claim(receipt,1,'notify',300000).state,'unknown');
 else assert.throws(()=>f.complete(receipt,claim),{data:{reason:'disposition_stale_completion'}});
 const result=f.claim(receipt,1,'notify',300000);assert.equal(result.state,'unknown');assert.equal(result.disposition.reason,'effect_outcome_unknown');
 assert.equal(result.closed_by,arrival.startsWith('same')?'order_uncertain':'version_changed');
 assert.throws(()=>f.complete(receipt,claim),{data:{reason:'disposition_claim_fenced'}});assert.equal(f.ledger.status().unknown_notification_effects,1);
});

test('duplicate callback at the same timestamp and version preserves the original claim',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),claim=f.claim(receipt),copy={...f.receipts.entries[0],eventId:'evt_'+digest('fixture same-version duplicate')};
 f.receipts.retain(copy);assert.deepEqual(f.claim(receipt),claim);const complete=f.complete(receipt,claim);
 assert.deepEqual(complete.disposition,attested);f.restart();assert.deepEqual(f.complete(receipt,claim),complete);
});

test('claim expiry, restart, and a backwards clock fence incomplete effects',async t=>{
 const f=ledgerFixture(t);await f.enroll();let receipt=await f.arrive(),claim=f.claim(receipt,1,'notify',1000);
 f.h.advance(1000);assert.equal(f.claim(receipt,1,'notify',1000).state,'unknown');
 assert.throws(()=>f.complete(receipt,claim),{data:{reason:'disposition_claim_fenced'}});
 assert.deepEqual(f.claim(receipt,2).disposition,{classification:'unresolved_gap',reason:'effect_outcome_unknown'});
 receipt=await f.arrive('v2');claim=f.claim(receipt,3);f.restart();
 assert.equal(f.claim(receipt,3).state,'unknown');assert.throws(()=>f.complete(receipt,claim),{data:{reason:'disposition_claim_fenced'}});
 receipt=await f.arrive('v3');claim=f.claim(receipt,4);f.h.advance(-1);
 assert.equal(f.ledger.status().unknown_notification_effects,3);assert.equal(f.ledger.status().new_effect_claims,'clock_regressed');
 assert.throws(()=>f.claim(receipt,5),{data:{reason:'disposition_clock_regressed'}});f.h.advance(1);
 assert.equal(f.claim(receipt,5).disposition.reason,'effect_outcome_unknown');assert.throws(()=>f.complete(receipt,claim),{data:{reason:'disposition_claim_fenced'}});
});

test('a first claim treats receipt evidence ahead of the clock as an unresolved ordering gap',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive();f.h.advance(-1);
 const result=f.claim(receipt);assert.equal(result.state,'completed');assert.deepEqual(result.disposition,{classification:'unresolved_gap',reason:'order_uncertain'});
 assert.equal(f.ledger.status().active_claims,0);
});

test('receipt identity, generation, owner, scope, epoch, and missing authority stay strict',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive();
 for(const change of [{scope:'beta'},{subscription_id:'sub_other'},{generation:'other-generation'},{version:digest('other')},{source:'other'},{record_id:'record-z'}])
  assert.throws(()=>f.claim({...receipt,...change}),{code:-32012});
 const missing={...receipt,event_id:'evt_'+digest('missing event')};assert.equal(f.claim(missing).disposition.reason,'receipt_unavailable');assert.equal(f.ledger.data.entries.length,0);
 const claim=f.claim(receipt),access=f.h.store.state.access[digest(['synthetic','alpha'])];access.epoch++;
 assert.throws(()=>f.complete(receipt,claim),{data:{reason:'disposition_stale_completion'}});
 assert.equal(f.claim(receipt).disposition.reason,'effect_outcome_unknown');
 access.status='unavailable';assert.throws(()=>f.ledger.read({receipts:[receipt]}),{code:-32015});access.status='authorized';
 const sub=f.h.store.state.subscriptions[0];sub.owner='other-owner';assert.throws(()=>f.claim(receipt),{code:-32012});sub.owner='fixture-owner';
 sub.generation='new-generation';assert.throws(()=>f.claim(receipt),{code:-32012});sub.generation=receipt.generation;
 f.h.advance(DELIVERY_RECEIPT_TTL);assert.equal(f.ledger.read({receipts:[receipt]}).dispositions[0].disposition.reason,'receipt_unavailable');
 assert.equal(f.ledger.status().unknown_notification_effects,1);
});

test('opaque versions enforce stale, out-of-order, and missing-record suppression',async t=>{
 const f=ledgerFixture(t);await f.enroll();const old=await f.arrive('v1'),claim=f.claim(old,1,'notify',300000),newer=await f.arrive('v2');
 assert.throws(()=>f.complete(old,claim),{data:{reason:'disposition_stale_completion'}});
 assert.deepEqual(f.claim(old,2).disposition,{classification:'suppressed',reason:'stale_version'});
 const fresh=f.claim(newer,3);f.complete(newer,fresh);await f.arrive('v1');
 assert.deepEqual(f.claim(old,4).disposition,{classification:'suppressed',reason:'out_of_order'});
 delete f.h.store.state.subscriptions[0].records['record-a'];
 assert.equal(f.claim(newer,5).disposition.reason,'record_unavailable');
});

test('two subscriptions for one version deduplicate notification evidence',async t=>{
 const f=ledgerFixture(t);await f.enroll();await f.enroll();const receipt=await f.arrive(),claim=f.claim(receipt);f.complete(receipt,claim);
 const copy={...f.receipts.entries.at(-1),eventId:'evt_'+digest('alternate callback')};f.receipts.retain(copy);
 assert.deepEqual(f.claim(f.dispositionReceiptBinding(copy),2).disposition,{classification:'suppressed',reason:'duplicate_version'});
 assert.throws(()=>f.claim(f.dispositionReceiptBinding(copy),1),{data:{reason:'disposition_operation_conflict'}});
});

test('operation budget exhaustion preserves digest work after receipt expiry',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive();
 for(let n=1;n<=8;n++){const claim=f.claim(receipt,n,'classify');f.complete(receipt,claim,{classification:'digest_pending'});}
 const saved=readFileSync(f.ledger.path,'utf8');assert.throws(()=>f.claim(receipt,9),{data:{reason:'disposition_budget_exhausted'}});
 assert.equal(readFileSync(f.ledger.path,'utf8'),saved);assert.equal(f.ledger.status().operation_capacity_blocked_entries,1);
 f.h.advance(DELIVERY_RECEIPT_TTL);assert.equal(f.ledger.status().counts.digest_pending,1);f.restart();assert.equal(f.ledger.status().counts.digest_pending,1);
});

test('full historical gap ledger blocks new effects without evicting unresolved entries',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),claim=f.claim(receipt,1,'classify');
 f.complete(receipt,claim,{classification:'unresolved_gap',reason:'content_unavailable'});
 const data=JSON.parse(readFileSync(f.ledger.path,'utf8')),template=data.entries[0];
 data.entries=Array.from({length:1000},(_,n)=>{const entry=structuredClone(template);entry.receipt.eventId='evt_'+digest(['historical gap',n]);entry.receipt.recordId=String(100000+n);entry.recordKey=f.ledger.recordKey(entry.receipt);entry.operations[0].operationId=operation(n+1000);entry.operations[0].fence=n+1;return entry;});
 data.nextFence=1001;writeFileSync(f.ledger.path,JSON.stringify(data));f.restart();
 assert.equal(f.ledger.status().storage,'available');assert.equal(f.ledger.status().new_effect_claims,'capacity_limited');assert.equal(f.ledger.status().counts.unresolved_gap,1000);
 const committed=readFileSync(f.ledger.path,'utf8');assert.throws(()=>f.claim(receipt,2),{data:{reason:'disposition_budget_exhausted'}});
 assert.equal(readFileSync(f.ledger.path,'utf8'),committed);f.h.advance(DELIVERY_RECEIPT_TTL);assert.equal(f.ledger.status().entries,1000);
});

test('corrupt ledger blocks claims while event capture and acknowledgements continue',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),claim=f.claim(receipt,1,'classify');f.complete(receipt,claim,{classification:'digest_pending'});
 const state=readFileSync(f.h.store.path,'utf8'),corrupt=JSON.stringify({schema:99,entries:[],fixture:'invalid'});writeFileSync(f.ledger.path,corrupt);
 assert.throws(()=>f.claim(receipt,2),{data:{reason:'disposition_storage_unavailable'}});
 assert.equal(f.h.engine.status().dispositions.storage,'unavailable');assert.equal(f.h.engine.status().dispositions.retained_receipts_without_disposition,null);assert.equal(f.h.engine.storageFault,false);
 await f.arrive('v2');assert.equal(f.h.deliveries.length,2);assert.equal(f.h.store.state.subscriptions[0].pending.length,0);assert.equal(f.receipts.entries.length,2);
 assert.notEqual(readFileSync(f.h.store.path,'utf8'),state);assert.equal(readFileSync(f.ledger.path,'utf8'),corrupt);
 f.restart();assert.equal(f.ledger.status().storage,'unavailable');await f.arrive('v3');assert.equal(f.h.deliveries.length,3);assert.equal(readFileSync(f.ledger.path,'utf8'),corrupt);
});

test('failed ledger rename preserves committed data and removes only its own temporary',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),claim=f.claim(receipt,1,'classify');f.complete(receipt,claim,{classification:'digest_pending'});
 const committed=readFileSync(f.ledger.path,'utf8'),rename=fs.renameSync;
 fs.renameSync=(from,to)=>{if(to===f.ledger.path)throw Object.assign(new Error('fixture rename failure'),{code:'EIO'});return rename(from,to);};syncBuiltinESMExports();
 try{assert.throws(()=>f.claim(receipt,2),{data:{reason:'disposition_storage_unavailable'}});}finally{fs.renameSync=rename;syncBuiltinESMExports();}
 assert.equal(readFileSync(f.ledger.path,'utf8'),committed);assert.equal(f.ledger.status().storage,'unavailable');
 assert.deepEqual(readdirSync(f.h.directory).filter(name=>name.startsWith('event-dispositions.json.')&&name.endsWith('.tmp')),[]);
 f.restart();assert.equal(f.ledger.status().storage,'available');assert.equal(f.ledger.status().counts.digest_pending,1);
});

test('unsafe ledger permissions and displaced writer lease refuse writes',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive();f.claim(receipt,1,'classify');const committed=readFileSync(f.ledger.path,'utf8');
 chmodSync(f.ledger.path,0o644);assert.equal(f.ledger.status().storage,'unavailable');assert.equal(readFileSync(f.ledger.path,'utf8'),committed);chmodSync(f.ledger.path,0o600);
 f.restart();const next=await f.arrive('v2'),prior=readFileSync(f.ledger.path,'utf8');unlinkSync(join(f.h.directory,'writer.lease',f.h.store.lease.entryName));
 assert.throws(()=>f.claim(next,2),{data:{reason:'disposition_storage_unavailable'}});assert.equal(readFileSync(f.ledger.path,'utf8'),prior);
});

test('a content classification gap can be retried under a new operation',async t=>{
 const f=ledgerFixture(t);await f.enroll();const receipt=await f.arrive(),first=f.claim(receipt,1,'classify');
 f.complete(receipt,first,{classification:'unresolved_gap',reason:'content_unavailable'});
 assert.equal(f.ledger.read({receipts:[receipt]}).dispositions[0].disposition.reason,'content_unavailable');
 const again=f.claim(receipt,2,'classify');assert.equal(again.state,'claimed');
 f.complete(receipt,again,{classification:'digest_pending'});const view=f.ledger.read({receipts:[receipt]}).dispositions[0];
 assert.deepEqual(view.disposition,{classification:'digest_pending'});assert.equal(view.operations.length,2);
 assert.equal(f.ledger.status().counts.unresolved_gap,0);assert.equal(f.ledger.status().counts.digest_pending,1);
 assert.equal(f.claim(receipt,3,'notify').state,'claimed');
});

test('a second source receipt binds its catalog metadata and isolates its record identity',async t=>{
 const f=ledgerFixture(t);await f.enroll('other');const binding=await f.arrive('v1','record-a','other');
 const saved=f.receipts.find(binding.event_id);assert.equal(saved.source,'other');assert.equal(saved.tenantKey,'tenant-a');
 assert.equal(f.receiptApi.validDeliveryReceipt(saved),true);
 const claim=f.claim(binding,1,'classify');assert.equal(claim.state,'claimed');
 assert.throws(()=>f.claim({...binding,tenant_key:'tenant-b'},2,'classify'),{code:-32012});
});
