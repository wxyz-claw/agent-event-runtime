import test from 'node:test';
import assert from 'node:assert/strict';
import {existsSync,writeFileSync} from 'node:fs';
import {receiptFixture} from './receipt-fixture.mjs';
import {digest} from '../../src/events-mcp/hash.mjs';

test('an abandoned receipt write from a stopped process does not block a later acknowledgement',t=>{
 const f=receiptFixture(t),temporary=f.receipts.path+'.abandoned.tmp';
 writeFileSync(temporary,'fixture partial write',{mode:0o600});
 const at=new Date(f.h.now()).toISOString();
 const receipt={eventId:'evt_'+digest('fixture receipt after interruption'),subscriptionId:'sub_fixture',generation:'gen_fixture',source:'synthetic',scope:'alpha',recordId:'record-a',version:digest('fixture version'),changeType:'created',observedAt:at,confirmedAt:at,proof:'callback_acknowledged'};
 assert.doesNotThrow(()=>f.receipts.retain(receipt));
 assert.deepEqual(f.receipts.find(receipt.eventId),receipt);
 assert.equal(existsSync(temporary),true);
});
