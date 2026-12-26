import test from 'node:test';
import assert from 'node:assert/strict';
import {receiptFixture} from './receipt-fixture.mjs';

test('acknowledged delivery identity survives restart without replaying an unchanged observation',async t=>{
 const f=receiptFixture(t);await f.enroll();const first=await f.arrive();
 assert.ok(first.receipt);const eventId=first.receipt.eventId;
 f.restart();
 await f.h.engine.wakeSource(f.source.id,'alpha');
 assert.equal(f.receipts.entries.length,1);assert.equal(f.receipts.find(eventId).eventId,eventId);
 assert.equal(f.h.store.state.subscriptions[0].pending.length,0);
 const second=await f.arrive('record-b','version-b');
 assert.ok(second.receipt);assert.notEqual(second.receipt.eventId,eventId);
 assert.equal(f.receipts.entries.length,2);
 assert.equal(f.h.store.state.subscriptions[0].pending.length,0);
});
