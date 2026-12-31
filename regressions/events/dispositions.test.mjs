import test from 'node:test';
import assert from 'node:assert/strict';
import {digest} from '../../src/events-mcp/hash.mjs';
import {receiptFixture} from './receipt-fixture.mjs';

const operation=n=>'op_'+String(n).padStart(32,'a');

test('claims bind to an acknowledged synthetic receipt and completed outcomes survive restart',async t=>{
 const f=receiptFixture(t);await f.enroll();const {receipt}=await f.arrive();
 assert.ok(receipt);const binding=f.dispositionReceiptBinding(receipt);
 const claim=f.ledger.claim({receipt:binding,operation_id:operation(1),intent:'classify'});
 assert.equal(claim.state,'claimed');
 const completed=f.ledger.complete({receipt:binding,operation_id:operation(1),fence:claim.fence,claim_token:claim.claim_token,disposition:{classification:'digest_pending'}});
 assert.equal(completed.disposition.classification,'digest_pending');
 f.restart();assert.deepEqual(f.ledger.complete({receipt:binding,operation_id:operation(1),fence:claim.fence,claim_token:claim.claim_token,disposition:{classification:'digest_pending'}}),completed);
 assert.equal(f.ledger.read({receipts:[binding]}).dispositions[0].disposition.classification,'digest_pending');
});

test('ambiguous notification completion and interrupted claims never authorize another effect',async t=>{
 const f=receiptFixture(t);await f.enroll();const {receipt}=await f.arrive();const binding=f.dispositionReceiptBinding(receipt);
 const claim=f.ledger.claim({receipt:binding,operation_id:operation(2),intent:'notify'});
 f.restart();const recovered=f.ledger.claim({receipt:binding,operation_id:operation(2),intent:'notify'});
 assert.equal(recovered.state,'unknown');assert.equal(recovered.disposition.reason,'effect_outcome_unknown');
 assert.throws(()=>f.ledger.complete({receipt:binding,operation_id:operation(2),fence:claim.fence,claim_token:claim.claim_token,disposition:{classification:'notified',evidence:{kind:'caller_attested_private_notification',reference:'att_'+'a'.repeat(32)}}}),{code:-32015});
 const another=f.ledger.claim({receipt:binding,operation_id:operation(3),intent:'notify'});
 assert.notEqual(another.state,'claimed');assert.equal(f.ledger.status().unknown_notification_effects,1);
});

test('notification evidence is caller-attested, duplicate versions are suppressed, and receipt identity is strict',async t=>{
 const f=receiptFixture(t);await f.enroll();const {receipt}=await f.arrive();const binding=f.dispositionReceiptBinding(receipt);
 const claim=f.ledger.claim({receipt:binding,operation_id:operation(4),intent:'notify'});
 const result=f.ledger.complete({receipt:binding,operation_id:operation(4),fence:claim.fence,claim_token:claim.claim_token,
  disposition:{classification:'notified',evidence:{kind:'caller_attested_private_notification',reference:'att_'+'b'.repeat(32)}}});
 assert.equal(result.notification_evidence,'caller_attested_not_service_verified');
 const duplicate={...receipt,eventId:'evt_'+'c'.repeat(64)};f.receipts.retain(duplicate);const other=f.dispositionReceiptBinding(duplicate);
 const suppressed=f.ledger.claim({receipt:other,operation_id:operation(5),intent:'notify'});
 assert.deepEqual(suppressed.disposition,{classification:'suppressed',reason:'duplicate_version'});
 assert.throws(()=>f.ledger.claim({receipt:{...binding,scope:'beta'},operation_id:operation(6),intent:'notify'}),{code:-32012});
});

test('invalid consumer classifications are rejected and unresolved reasons remain finite',async t=>{
 const f=receiptFixture(t);await f.enroll();const {receipt}=await f.arrive();const binding=f.dispositionReceiptBinding(receipt);
 const claim=f.ledger.claim({receipt:binding,operation_id:operation(7),intent:'classify'});
 for(const disposition of [{classification:'suppressed',reason:'free form'}, {classification:'notified'}, {classification:'digest_pending',text:'payload'}])
  assert.throws(()=>f.ledger.complete({receipt:binding,operation_id:operation(7),fence:claim.fence,claim_token:claim.claim_token,disposition}),{code:-32602});
});

test('an expired claim becomes an unknown effect and blocks a second notification',async t=>{
 const f=receiptFixture(t);await f.enroll();const {receipt}=await f.arrive();const binding=f.dispositionReceiptBinding(receipt);
 const args={receipt:binding,operation_id:operation(8),intent:'notify',lease_ms:1000};
 const claim=f.ledger.claim(args);assert.equal(claim.state,'claimed');f.h.advance(1000);
 const recovered=f.ledger.claim(args);assert.equal(recovered.state,'unknown');
 assert.equal(recovered.disposition.reason,'effect_outcome_unknown');
 assert.notEqual(f.ledger.claim({...args,operation_id:operation(9)}).state,'claimed');
});

test('unavailable authorization fails closed and fences an in-flight classification',async t=>{
 const f=receiptFixture(t);await f.enroll();const {receipt}=await f.arrive();const binding=f.dispositionReceiptBinding(receipt);
 const access=f.h.store.state.access[digest(['synthetic','alpha'])];
 const claim=f.ledger.claim({receipt:binding,operation_id:operation(10),intent:'classify'});
 access.status='unavailable';
 assert.throws(()=>f.ledger.complete({receipt:binding,operation_id:operation(10),fence:claim.fence,claim_token:claim.claim_token,disposition:{classification:'digest_pending'}}),{code:-32015});
 assert.equal(f.ledger.status().unknown_notification_effects,0);
 assert.equal(f.ledger.data.entries[0].operations[0].state,'unknown');
});

test('a backwards consumer clock blocks claims after committed ledger activity',async t=>{
 const f=receiptFixture(t);await f.enroll();const {receipt}=await f.arrive();const binding=f.dispositionReceiptBinding(receipt);
 f.h.advance(-1);
 assert.throws(()=>f.ledger.claim({receipt:binding,operation_id:operation(11),intent:'notify'}),{code:-32015});
 assert.equal(f.ledger.status().new_effect_claims,'clock_regressed');
});

test('unchanged disposition reads check storage without copying the ledger and still expire claims',async t=>{
 const f=receiptFixture(t);await f.enroll();const {receipt}=await f.arrive();
 const binding=f.dispositionReceiptBinding(receipt);
 const args={receipt:binding,operation_id:operation(12),intent:'notify',lease_ms:1000};
 const claim=f.ledger.claim(args),before=f.ledger.data;
 const clone=globalThis.structuredClone;
 let copies=0,reads=0;
 t.mock.method(globalThis,'structuredClone',(value,...options)=>{
  if(value===before)copies++;
  return clone(value,...options);
 });
 const read=f.ledger.readDisk.bind(f.ledger);
 t.mock.method(f.ledger,'readDisk',()=>{reads++;return read();});
 f.h.advance(999);
 assert.equal(f.ledger.status().active_claims,1);
 assert.equal(f.ledger.read({receipts:[binding]}).dispositions[0].operations[0].state,'claimed');
 assert.deepEqual(f.ledger.claim(args),claim);
 assert.equal(reads,3);
 assert.equal(copies,0);
 f.h.advance(1);
 assert.equal(f.ledger.status().unknown_notification_effects,1);
 assert.equal(before.entries[0].operations[0].state,'claimed');
 assert.equal(f.ledger.claim(args).state,'unknown');
});

test('disposition sweep upgrades a legacy unknown and prunes only known outcomes at the receipt deadline',async t=>{
 const f=receiptFixture(t);await f.enroll();
 const outcomes=[{classification:'suppressed',reason:'policy_suppressed'},{classification:'unresolved_gap',reason:'effect_outcome_unknown'}];
 for(const [i,disposition] of outcomes.entries()){
  const {receipt}=await f.arrive('record-'+i),binding=f.dispositionReceiptBinding(receipt);
  const operation_id=operation(13+i),claim=f.ledger.claim({receipt:binding,operation_id,intent:'notify'});
  f.ledger.complete({receipt:binding,operation_id,fence:claim.fence,claim_token:claim.claim_token,disposition});
 }
 const legacy=structuredClone(f.ledger.data);
 legacy.entries[1].operations[0].state='completed';
 f.ledger.commit(legacy);
 f.ledger.sweep();
 assert.equal(f.ledger.data.entries[1].operations[0].state,'unknown');
 f.h.advance(f.receiptApi.DELIVERY_RECEIPT_TTL-1);
 assert.equal(f.ledger.status().entries,2);
 f.h.advance(1);
 assert.equal(f.ledger.status().entries,1);
 assert.equal(f.ledger.status().unknown_notification_effects,1);
});
