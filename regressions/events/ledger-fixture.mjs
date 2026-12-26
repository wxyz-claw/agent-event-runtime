import {createCatalog,createDeliveredEvents,createDispositionModule,createProfile,receiptRule} from '../../src/events-mcp/index.mjs';
import {digest} from '../../src/events-mcp/hash.mjs';
import {SECRET,setup,syntheticSource} from './helpers.mjs';

const tenantRule=receiptRule({fields:['tenantKey'],valid:receipt=>receipt.tenantKey==='tenant-a',
 fromEvent:(_subscription,event)=>({tenantKey:event.data.tenant_key}),
 bound:()=>true});

export function ledgerFixture(t){
 const rows=new Map([['synthetic',[]],['other',[]]]);
 const base=syntheticSource({startedAt:0,now:()=>0,observe:scope=>scope==='alpha'?structuredClone(rows.get('synthetic')):[]});
 const source={...base,id:'synthetic'};
 const other={...base,id:'other',contextKeys:['tenant_key'],async snapshot(scope,{subscriptions}){
  if(!['alpha','beta'].includes(scope))throw new Error('fixture_scope_invalid');
  const values=scope==='alpha'?rows.get('other'):[];
  return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,structuredClone(values)])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'complete_synthetic_snapshot_v1'}]))};
 }};
 const catalog=createCatalog([source,{...other,receipt:tenantRule}]);const receiptApi=createDeliveredEvents(catalog);let receipts,ledger;
 const h=setup(t,{sources:[source,other],profile:createProfile(catalog),sessionMs:null,maxTtlMs:86400000,
  retainDelivery:(sub,event,at)=>receipts?.retain(receiptApi.deliveryReceipt(sub,event,at))});
 const {DispositionLedger,dispositionReceiptBinding}=createDispositionModule({catalog,receiptApi});
 const attach=()=>{receipts=new receiptApi.DeliveredEvents(h.store,{now:h.now});ledger=new DispositionLedger(h.engine,receipts);h.engine.dispositionStatus=()=>ledger.status();};attach();
 const params=(id='synthetic',scope='alpha')=>({name:`${id}.record.changed`,arguments:{scope_id:scope},delivery:{mode:'webhook',url:'https://receiver.example.test',secret:SECRET},ttlMs:86400000});
 return{h,catalog,source,other,params,receiptApi,get receipts(){return receipts;},get ledger(){return ledger;},
  async enroll(id='synthetic',scope='alpha'){await h.engine.subscribe(params(id,scope));await h.engine.tick();},
  async arrive(value='v1',id='record-a',sourceId='synthetic'){
   h.advance(60000);const next={id,version:digest(value),...(sourceId==='other'?{context:{tenant_key:'tenant-a'}}:{})};
   rows.set(sourceId,[...rows.get(sourceId).filter(row=>row.id!==id),next]);await h.engine.tick();
   const saved=receipts.entries.at(-1);return saved?dispositionReceiptBinding(saved):null;
  },
  restart(){h.restart();attach();},
  claim(receipt,n=1,intent='notify',lease_ms){return ledger.claim({receipt,operation_id:'op_'+digest(['synthetic-operation',n]),intent,...(lease_ms!==undefined?{lease_ms}:{})});},
  complete(receipt,claim,outcome={classification:'notified',evidence:{kind:'caller_attested_private_notification',reference:'att_'+digest('fixture-reference')}}){
   return ledger.complete({receipt,operation_id:claim.operationId??claim.operation_id,fence:claim.fence,claim_token:claim.claimToken??claim.claim_token,disposition:outcome});
  },dispositionReceiptBinding};
}
