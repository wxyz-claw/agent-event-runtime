import test from 'node:test';
import assert from 'node:assert/strict';
import fs,{readFileSync,statSync,writeFileSync,readdirSync} from 'node:fs';
import {syncBuiltinESMExports} from 'node:module';
import {createDeliveredEvents,DELIVERY_RECEIPT_TTL} from '../../src/events-mcp/delivered-events.mjs';
import {digest} from '../../src/events-mcp/hash.mjs';
import {receiptFixture} from './receipt-fixture.mjs';

const receiptAt=now=>({eventId:'evt_'+digest('fixture receipt '+now),subscriptionId:'sub_fixture',generation:'gen_fixture',source:'synthetic',scope:'alpha',recordId:'record-a',version:digest('fixture version'),changeType:'created',observedAt:new Date(now).toISOString(),confirmedAt:new Date(now).toISOString(),proof:'callback_acknowledged'});

test('receipts persist metadata without changing engine state and expire at their fixed TTL',t=>{
 const f=receiptFixture(t),before=structuredClone(f.h.store.state),receipt=receiptAt(f.h.now());
 f.receipts.retain(receipt);assert.deepEqual(f.receipts.find(receipt.eventId),receipt);assert.deepEqual(f.h.store.state,before);
 assert.equal(statSync(f.receipts.path).mode&0o777,0o600);
 assert.deepEqual(new f.receiptApi.DeliveredEvents(f.h.store,{now:f.h.now}).find(receipt.eventId),receipt);
 assert.ok(!readFileSync(f.receipts.path,'utf8').includes('fixture payload text'));
 f.h.advance(DELIVERY_RECEIPT_TTL);assert.equal(f.receipts.find(receipt.eventId),null);
 assert.deepEqual(JSON.parse(readFileSync(f.receipts.path,'utf8')).entries,[]);
});

test('startup removes expired receipt metadata durably without another acknowledgement',t=>{
 const f=receiptFixture(t),receipt=receiptAt(f.h.now());f.receipts.retain(receipt);f.h.advance(DELIVERY_RECEIPT_TTL);
 const reopened=new f.receiptApi.DeliveredEvents(f.h.store,{now:f.h.now});assert.deepEqual(reopened.entries,[]);
 assert.deepEqual(JSON.parse(readFileSync(f.receipts.path,'utf8')).entries,[]);
});

test('duplicate receipts preserve original identity and retention; malformed files fail closed',t=>{
 const f=receiptFixture(t),receipt=receiptAt(f.h.now());f.receipts.retain(receipt);f.h.advance(1000);
 f.receipts.retain({...receipt,confirmedAt:new Date(f.h.now()).toISOString()});assert.deepEqual(f.receipts.find(receipt.eventId),receipt);
 assert.throws(()=>f.receipts.retain({...receipt,recordId:'other-record'}),{code:-32015});
 writeFileSync(f.receipts.path,JSON.stringify({schema:1,entries:[{...receipt,unexpected:'value'}]}));
 assert.throws(()=>new f.receiptApi.DeliveredEvents(f.h.store),{message:'delivery_receipts_unavailable'});
});

test('receipt query timestamps accept offsets and fractions and reject invalid calendar values',t=>{
 const f=receiptFixture(t),receipt=receiptAt(f.h.now());f.receipts.retain(receipt);
 for(const since of ['2026-10-02T00:00:00Z','2026-10-01T20:00:00-04:00','2026-10-02t00:00:00z','2026-10-02T00:00:00.000Z'])
  assert.deepEqual(f.receipts.recent({since}),[receipt]);
 assert.deepEqual(f.receipts.recent({since:'2026-10-02T00:00:00.0001Z'}),[]);
 assert.deepEqual(f.receipts.recent({since:'2026-10-02T00:00:01+00:00'}),[]);
 for(const since of ['2026-02-30T00:00:00Z','2026-10-02T24:00:00Z','2026-10-02T00:00:00','2026-10-02T00:00:00+24:00'])
  assert.throws(()=>f.receipts.recent({since}),{code:-32602});
});

test('a failed receipt rename removes its own temp and preserves the prior durable receipt',t=>{
 const f=receiptFixture(t),first=receiptAt(f.h.now());f.receipts.retain(first);const committed=readFileSync(f.receipts.path,'utf8'),rename=fs.renameSync;
 fs.renameSync=(from,to)=>{if(to===f.receipts.path)throw Object.assign(new Error('fixture receipt write failure'),{code:'EIO'});return rename(from,to);};syncBuiltinESMExports();
 const second={...first,eventId:'evt_'+digest('fixture second receipt'),recordId:'record-b'};
 try{assert.throws(()=>f.receipts.retain(second),{code:'EIO'});}finally{fs.renameSync=rename;syncBuiltinESMExports();}
 assert.equal(readFileSync(f.receipts.path,'utf8'),committed);assert.deepEqual(f.receipts.entries,[first]);
 assert.deepEqual(readdirSync(f.h.directory).filter(name=>name.startsWith('delivered-events.json.')&&name.endsWith('.tmp')),[]);
 f.receipts.retain(second);assert.equal(f.receipts.entries.length,2);
});
