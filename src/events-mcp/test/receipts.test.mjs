import test from 'node:test';
import assert from 'node:assert/strict';
import {createDeliveredEvents} from '../delivered-events.mjs';
import {createDispositionModule} from '../dispositions.mjs';

const rule=Object.freeze({
 fields:Object.freeze(['tenantKey']),
 valid:receipt=>receipt.tenantKey==='tenant-a',
 fromEvent:(_subscription,event)=>({tenantKey:event.data.tenant_key}),
 bound:(receipt,subscription)=>subscription.tenantKey===receipt.tenantKey,
});
const catalog=Object.freeze({
 RECEIPT_SOURCES:Object.freeze(['sample-feed']),
 receiptRules:source=>source==='sample-feed'?rule:null,
 eventNames:source=>source==='sample-feed'?['sample-feed.item.created','sample-feed.item.modified']:[],
});

test('receipt and disposition factories accept an explicit synthetic source catalog',()=>{
 const receipts=createDeliveredEvents(catalog);
 const dispositions=createDispositionModule({catalog,receiptApi:receipts,suppressionReasons:['policy_suppressed']});
 const at='2026-01-02T03:04:05.000Z';
 const subscription={id:'sub_sample',generation:'gen_sample',scope:'scope_sample',tenantKey:'tenant-a'};
 const event={eventId:'evt_'+'a'.repeat(64),name:'sample-feed.item.created',timestamp:at,data:{source:'sample-feed',record_id:'record_sample',version:'b'.repeat(64),change_type:'created',tenant_key:'tenant-a'}};
 const receipt=receipts.deliveryReceipt(subscription,event,at);
 assert.equal(receipts.validDeliveryReceipt(receipt),true);
 assert.deepEqual(dispositions.dispositionReceiptBinding(receipt),{
  event_id:receipt.eventId,subscription_id:receipt.subscriptionId,generation:receipt.generation,
  source:'sample-feed',scope:'scope_sample',record_id:'record_sample',version:'b'.repeat(64),tenant_key:'tenant-a',
 });
 assert.equal(receipts.validDeliveryReceipt({...receipt,tenantKey:'tenant-b'}),false);
});
