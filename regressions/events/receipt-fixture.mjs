import {createCatalog,createDeliveredEvents,createDispositionModule,createProfile,dispatcher} from '../../src/events-mcp/index.mjs';
import {digest} from '../../src/events-mcp/hash.mjs';
import {setup,syntheticSource} from './helpers.mjs';

export function receiptFixture(t,{post}={}){
 let rows=[];const source=syntheticSource({startedAt:0,now:()=>0,observe:scope=>scope==='alpha'?structuredClone(rows):[]});
 const catalog=createCatalog([source]);const receiptApi=createDeliveredEvents(catalog);let receipts;
 const h=setup(t,{sources:[source],profile:createProfile(catalog),post,
  retainDelivery:(subscription,event,at)=>receipts?.retain(receiptApi.deliveryReceipt(subscription,event,at))});
 receipts=new receiptApi.DeliveredEvents(h.store,{now:h.now});
 const {DispositionLedger,dispositionReceiptBinding}=createDispositionModule({catalog,receiptApi});
 let ledger=new DispositionLedger(h.engine,receipts);const dispatch=dispatcher(h.engine);
 const meta={'io.modelcontextprotocol/protocolVersion':'2026-07-28','io.modelcontextprotocol/clientCapabilities':{}};
 const enroll=async()=>dispatch('events/subscribe',{_meta:meta,...h.params('created')});
 const arrive=async(id='record-a',version='version-a')=>{
  if(h.store.state.subscriptions.some(subscription=>subscription.baselinePending))await h.engine.wakeSource(source.id,'alpha');
  rows=[{id,version:digest(version)}];
  const result=await h.engine.wakeSource(source.id,'alpha');
  return{result,receipt:receipts.entries.at(-1)??null};
 };
 const restart=()=>{h.restart();receipts=new receiptApi.DeliveredEvents(h.store,{now:h.now});ledger=new DispositionLedger(h.engine,receipts);return ledger;};
 return{h,source,catalog,receiptApi,get receipts(){return receipts;},get ledger(){return ledger;},dispatch,meta,enroll,arrive,restart,dispositionReceiptBinding};
}
