import {EventStore,EventEngine,createCatalog,createDeliveredEvents,createDispositionModule} from '../../src/events-mcp/index.mjs';
import {syntheticSource} from './helpers.mjs';

const catalog=createCatalog([{id:'synthetic',recordType:'record'}]);
const receiptApi=createDeliveredEvents(catalog);
export const {DeliveredEvents}=receiptApi;
const {DispositionLedger}=createDispositionModule({catalog,receiptApi});

// Reopen all durable artifacts from one directory. No reader or timer runs on open.
export function openFixture(directory){
 const store=new EventStore(directory);
 try{
  const receipts=new DeliveredEvents(store);
  const engine=new EventEngine({store,owner:'fixture-owner',sources:[syntheticSource({startedAt:0})],
   sessionMs:null,maxTtlMs:3600000,enrollmentQuietMs:5000,
   retainDelivery(sub,event,at){
    try{receipts.retain(receiptApi.deliveryReceipt(sub,event,at));}
    catch(error){
     try{receipts.assertWritable();}catch{engine.failStorage();}
     throw error;
    }
   }});
  receipts.reconcilePending(engine);
  const dispositions=new DispositionLedger(engine,receipts);
  const readDeliveries=args=>({deliveries:receipts.recent(args,r=>{
   const sub=engine.active(r.subscriptionId,r.generation);
   return !!sub && !sub.blocked && !sub.baselinePending && sub.scope===r.scope && sub.source===r.source;
  })});
  return{store,engine,dispositions,readDeliveries,stop(){engine.pause();store.close();}};
 }catch(error){store.close();throw error;}
}
