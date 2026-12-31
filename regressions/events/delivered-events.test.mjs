import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,statSync,writeFileSync} from 'node:fs';
import {createDeliveredEvents,DELIVERY_RECEIPT_TTL} from '../../src/events-mcp/delivered-events.mjs';
import {digest} from '../../src/events-mcp/hash.mjs';
import {receiptFixture} from './receipt-fixture.mjs';

test('delivery receipts persist metadata only, preserve engine state, and expire',t=>{
 const f=receiptFixture(t),before=structuredClone(f.h.store.state),at=new Date(f.h.now()).toISOString();
 const subscription={id:'sub_fixture',generation:'gen_fixture',scope:'alpha'};
 const event={eventId:'evt_'+digest('fixture event'),name:'synthetic.record.created',timestamp:at,data:{source:'synthetic',record_id:'record-a',version:digest('fixture version'),change_type:'created'}};
 const receipt=f.receiptApi.deliveryReceipt(subscription,event,at);
 f.receipts.retain(receipt);
 assert.deepEqual(f.receipts.find(receipt.eventId),receipt);assert.deepEqual(f.h.store.state,before);
 assert.equal(statSync(f.receipts.path).mode&0o777,0o600);
 assert.deepEqual(new f.receiptApi.DeliveredEvents(f.h.store,{now:f.h.now}).find(receipt.eventId),receipt);
 assert.equal(readFileSync(f.receipts.path,'utf8').includes('fixture version'),false);
 f.h.advance(DELIVERY_RECEIPT_TTL);assert.equal(f.receipts.find(receipt.eventId),null);
 assert.deepEqual(JSON.parse(readFileSync(f.receipts.path,'utf8')).entries,[]);
});

test('duplicate receipts do not extend retention or replace identity; invalid receipt files fail closed',t=>{
 const f=receiptFixture(t),at=new Date(f.h.now()).toISOString();
 const receipt={eventId:'evt_'+digest('fixture duplicate'),subscriptionId:'sub_fixture',generation:'gen_fixture',source:'synthetic',scope:'alpha',recordId:'record-a',version:digest('fixture version'),changeType:'created',observedAt:at,confirmedAt:at,proof:'callback_acknowledged'};
 f.receipts.retain(receipt);f.h.advance(1000);f.receipts.retain({...receipt,confirmedAt:new Date(f.h.now()).toISOString()});
 assert.deepEqual(f.receipts.find(receipt.eventId),receipt);
 assert.throws(()=>f.receipts.retain({...receipt,recordId:'record-b'}),{code:-32015});
 writeFileSync(f.receipts.path,JSON.stringify({schema:1,entries:[{...receipt,unexpected:'value'}]}));
 assert.throws(()=>new f.receiptApi.DeliveredEvents(f.h.store),{message:'delivery_receipts_unavailable'});
});

test('delivery query timestamps compare normalized instants and reject impossible values',t=>{
 const f=receiptFixture(t),at=new Date(f.h.now()).toISOString();
 const receipt={eventId:'evt_'+digest('fixture query'),subscriptionId:'sub_fixture',generation:'gen_fixture',source:'synthetic',scope:'alpha',recordId:'record-a',version:digest('fixture version'),changeType:'created',observedAt:at,confirmedAt:at,proof:'callback_acknowledged'};
 f.receipts.retain(receipt);
 assert.deepEqual(f.receipts.recent({since:at}),[receipt]);
 assert.deepEqual(f.receipts.recent({since:'2026-10-02T00:00:00-04:00'}),[]);
 for(const since of ['2026-02-30T00:00:00Z','2026-10-02T24:00:00Z','2026-10-02T00:00:00'])assert.throws(()=>f.receipts.recent({since}),{code:-32602});
});

test('receipt lookups reuse only the next expiry and always honor an earlier insert or explicit prune',t=>{
 const f=receiptFixture(t),at=new Date(f.h.now()).toISOString();
 const receipt={eventId:'evt_'+digest('recent'),subscriptionId:'sub_fixture',generation:'gen_fixture',source:'synthetic',scope:'alpha',recordId:'record-a',version:digest('fixture version'),changeType:'created',observedAt:at,confirmedAt:at,proof:'callback_acknowledged'};
 f.receipts.retain(receipt);
 const first=f.receipts.find(receipt.eventId);
 first.recordId='elsewhere';
 const parse=Date.parse;let scans=0;
 t.mock.method(Date,'parse',x=>{if(x===at)scans++;return parse(x);});
 for(let i=0;i<20;i++)assert.deepEqual(f.receipts.find(receipt.eventId),receipt);
 assert.equal(scans,0);
 const earlier=new Date(f.h.now()-100).toISOString(),old={...receipt,eventId:'evt_'+digest('earlier'),confirmedAt:earlier,observedAt:earlier};
 f.receipts.retain(old);
 f.h.advance(DELIVERY_RECEIPT_TTL-101);
 assert.deepEqual(f.receipts.find(old.eventId),old);
 f.h.advance(1);
 assert.equal(f.receipts.find(old.eventId),null);
 assert.deepEqual(f.receipts.find(receipt.eventId),receipt);
 f.receipts.prune(()=>false);
 assert.equal(f.receipts.find(receipt.eventId),null);
 assert.deepEqual(JSON.parse(readFileSync(f.receipts.path,'utf8')).entries,[]);
});
