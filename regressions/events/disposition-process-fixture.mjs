// Fabricated metadata and file sinks only. Never invokes a provider or network.
import fs,{writeFileSync,readFileSync,existsSync,writeSync} from 'node:fs';
import {syncBuiltinESMExports} from 'node:module';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {EventStore} from '../../src/events-mcp/store.mjs';
import {EventEngine} from '../../src/events-mcp/engine.mjs';
import {createCatalog,createDeliveredEvents,createDispositionModule} from '../../src/events-mcp/index.mjs';
import {randomBytes} from 'node:crypto';
const catalog=createCatalog([{id:'synthetic',recordType:'record'}]);
const receiptApi=createDeliveredEvents(catalog);
const {DeliveredEvents,deliveryReceipt}=receiptApi;
export const {DispositionLedger,dispositionReceiptBinding}=createDispositionModule({catalog,receiptApi});
import {digest} from '../../src/events-mcp/hash.mjs';

export const FIXTURE_TIME=Date.UTC(2026,9,31);
export const FIXTURE_OPERATION='op_'+digest('synthetic-crash-operation');
export const FIXTURE_NOTIFIED={classification:'notified',evidence:{kind:'caller_attested_private_notification',reference:'att_'+digest('synthetic-file-sink-only')}};
const park=value=>{writeSync(1,JSON.stringify(value)+'\n');Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0);throw Error('synthetic_park_returned');};
export function openSyntheticDispositions(directory,{stage,Engine=EventEngine,withLedger=true}={}){
 let time=FIXTURE_TIME+60000,rows=[],receipts,ledger;
 const store=new EventStore(directory),deliveries=[];
 time=Math.max(time,...store.state.subscriptions.map(s=>Date.parse(s.lastSuccessfulScanAt)).filter(Number.isFinite));
 const source={id:'synthetic',recordType:'record',scopeKey:'scope_id',scopes:['42'],contract:'synthetic_crash_v1',pollMs:60000,authorize:async()=>{},snapshot:async(_scope,{subscriptions})=>({complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,structuredClone(rows)])),checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'synthetic_crash_v1'}]))})};
 const engine=new Engine({store,owner:'fixture-owner',sources:[source],now:()=>time,sessionMs:null,maxTtlMs:86400000,
  retainDelivery:(sub,event,at)=>receipts.retain(deliveryReceipt(sub,event,at)),
  post:async(_url,_headers,body)=>{
   const message=JSON.parse(body);if(message.type==='verification')return{ok:true,status:200,body};
   deliveries.push(message.eventId);
   const path=join(directory,'synthetic-ack-sink.json'),acks=existsSync(path)?JSON.parse(readFileSync(path,'utf8')):[];
   writeFileSync(path,JSON.stringify([...acks,message.eventId]),{mode:0o600});
   if(stage==='remote_ack')park({stage,event_id:message.eventId});
   return{ok:true,status:200,body:'{}'};
  }});
 receipts=new DeliveredEvents(store,{now:()=>time});
 if(Engine===EventEngine)receipts.reconcilePending(engine);
 if(withLedger){ledger=new DispositionLedger(engine,receipts);engine.dispositionStatus=()=>ledger.status();}
 rows=Object.entries(store.state.subscriptions[0]?.records??{}).map(([id,version])=>({id,version}));
 const save=store.save.bind(store);store.save=()=>{
  save();const sub=store.state.subscriptions[0];
  if(stage==='checkpoint' && sub?.pending.length)park({stage,event_id:sub.pending[0].event.eventId});
  if(stage==='outbox_removed' && sub && !sub.pending.length && receipts.entries.length)park({stage,event_id:receipts.entries.at(-1).eventId});
 };
 const retain=receipts.retain.bind(receipts);receipts.retain=r=>{retain(r);if(stage==='receipt_commit')park({stage,event_id:r.eventId});};
 const params={name:'synthetic.record.changed',arguments:{scope_id:'42'},delivery:{mode:'webhook',url:'https://receiver.example.test',secret:'whsec_'+randomBytes(32).toString('base64')},ttlMs:86400000};
 return{store,engine,receipts,ledger,deliveries,params,
  setRows(value){rows=value;},advance(ms){time+=ms;},
  async seed(){
   time=FIXTURE_TIME;await engine.subscribe(params);await engine.tick();time+=60000;rows=[{id:'123',version:digest('synthetic-version')}];await engine.tick();
   return dispositionReceiptBinding(receipts.entries.at(-1));
  }
 };
}

if(process.argv[1]===fileURLToPath(import.meta.url)){
 const [directory,stage]=process.argv.slice(2);
 if(!directory || !['checkpoint','remote_ack','receipt_temp','receipt_commit','outbox_removed','claim_temp','claim_commit','effect','complete_commit','ambiguous_complete_commit'].includes(stage))throw Error('synthetic_arguments_required');
 if(['receipt_temp','claim_temp'].includes(stage)){
  const open=fs.openSync,close=fs.closeSync,sync=fs.fsyncSync,paths=new Map();
  fs.openSync=(path,...args)=>{const fd=open(path,...args);paths.set(fd,String(path));return fd;};
  fs.closeSync=fd=>{paths.delete(fd);return close(fd);};
  fs.fsyncSync=fd=>{
   sync(fd);const path=paths.get(fd)??'';
   if(stage==='receipt_temp' && path.startsWith(join(directory,'delivered-events.json.')) && path.endsWith('.tmp') || stage==='claim_temp' && path.startsWith(join(directory,'event-dispositions.json.')) && path.endsWith('.tmp'))park({stage});
  };syncBuiltinESMExports();
 }
 const f=openSyntheticDispositions(directory,{stage});const receipt=await f.seed();
 const claim=f.ledger.claim({receipt,operation_id:FIXTURE_OPERATION,intent:'notify'});
 if(stage==='claim_commit')park({stage,receipt,claim});
 if(['effect','ambiguous_complete_commit'].includes(stage)){
  writeFileSync(join(directory,'synthetic-effect-sink.json'),JSON.stringify({event_id:receipt.event_id,operation_id:FIXTURE_OPERATION,effects:1}),{mode:0o600});
  if(stage==='effect')park({stage,receipt,claim});
 }
 const complete=f.ledger.complete({receipt,operation_id:FIXTURE_OPERATION,fence:claim.fence,claim_token:claim.claim_token,disposition:stage==='ambiguous_complete_commit'?{classification:'unresolved_gap',reason:'effect_outcome_unknown'}:FIXTURE_NOTIFIED});
 if(['complete_commit','ambiguous_complete_commit'].includes(stage))park({stage,receipt,claim,complete});
 throw Error('synthetic_stage_did_not_park');
}
