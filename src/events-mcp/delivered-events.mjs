import {readFileSync,openSync,closeSync,writeFileSync,renameSync,unlinkSync,fsyncSync,constants,fstatSync} from 'node:fs';
import {randomUUID} from 'node:crypto';
import {isDeepStrictEqual} from 'node:util';
import {join} from 'node:path';
import {EventError} from './webhook.mjs';

export const DELIVERY_RECEIPT_TTL=86400000;
export function createDeliveredEvents(catalog,{scopeForReceipt=(subscription)=>subscription.scope}={}){
 if(!catalog || !Array.isArray(catalog.RECEIPT_SOURCES) || typeof catalog.receiptRules!=='function' || typeof catalog.eventNames!=='function' || typeof scopeForReceipt!=='function')throw new TypeError('receipt_catalog_required');
const MAX_RECEIPTS=1000,MAX_BYTES=1048576;
const id=value=>typeof value==='string' && /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/.test(value);
const time=value=>typeof value==='string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(value) && Number.isFinite(Date.parse(value)) && new Date(Date.parse(value)).toISOString()===value;
const DATE_TIME_FILTER_PATTERN='^(\\d{4})-(0[1-9]|1[0-2])-(0[1-9]|[12]\\d|3[01])[Tt]([01]\\d|2[0-3]):([0-5]\\d):([0-5]\\d)(?:\\.(\\d+))?([Zz]|[+-](?:[01]\\d|2[0-3]):[0-5]\\d)$';
function filterTime(value){
 if(typeof value!=='string' || value.length>128)return null;
 const m=value.match(new RegExp(DATE_TIME_FILTER_PATTERN));if(!m)return null;
 const year=Number(m[1]),month=Number(m[2]),day=Number(m[3]),days=[31,year%4===0 && (year%100!==0 || year%400===0)?29:28,31,30,31,30,31,31,30,31,30,31];
 const at=Date.parse(value);if(day>days[month-1] || !Number.isFinite(at))return null;
 // Receipts have integer millisecond precision. Round a finer lower bound up
 // rather than including a receipt that precedes it by a fraction of a ms.
 return at+(/[^0]/.test((m[7]??'').slice(3))?1:0);
}
const fields=['eventId','subscriptionId','generation','source','scope','recordId','version','changeType','observedAt','confirmedAt','proof'];
const receiptFields=r=>[...fields,...(catalog.receiptRules(r?.source)?.fields??[]),...(r?.eventName!==undefined?['eventName']:[])];
// Common shape first, then the source's own rules from the catalog.
function validDeliveryReceipt(receipt, catalog){
 if(!receipt || Array.isArray(receipt))return false;
 const rules=catalog.receiptRules(receipt.source);
 return !!rules && Object.keys(receipt).sort().join(',')===receiptFields(receipt).sort().join(',') &&
  ['eventId','subscriptionId','generation','scope','recordId'].every(key=>id(receipt[key])) &&
  (receipt.eventName===undefined || catalog.eventNames(receipt.source).includes(receipt.eventName)) &&
  rules.valid(receipt)===true &&
  /^[a-f0-9]{64}$/.test(receipt.version) && ['created','modified'].includes(receipt.changeType) &&
  ['callback_acknowledged','parent_callback_observed'].includes(receipt.proof) && time(receipt.observedAt) && time(receipt.confirmedAt) && receipt.confirmedAt>=receipt.observedAt;
}

// Metadata only, outside the engine's rollback-compatible state schema. The
// owning EventStore's writer lock also protects this bounded sidecar.
class DeliveredEvents {
 #uncertain=false;
 #pruneAt=-Infinity;
 constructor(store,{now=Date.now}={}){
  this.store=store;this.now=now;this.path=join(store.directory,'delivered-events.json');this.entries=[];
  try{
   store.check(this.path);
   const fd=openSync(this.path,constants.O_RDONLY|constants.O_NOFOLLOW);
   try{
    const info=fstatSync(fd);
    if(!info.isFile() || info.size>MAX_BYTES || info.mode&0o077 || info.uid!==process.getuid())throw new Error('invalid_delivery_receipts');
    const data=JSON.parse(readFileSync(fd,'utf8'));
    if(data.schema!==1 || Object.keys(data).sort().join(',')!=='entries,schema' || !Array.isArray(data.entries) || data.entries.length>MAX_RECEIPTS ||
       data.entries.some(r=>!validDeliveryReceipt(r,catalog)) || new Set(data.entries.map(r=>r.eventId)).size!==data.entries.length)throw new Error('invalid_delivery_receipts');
    this.entries=data.entries;
   }finally{closeSync(fd);}
  }catch(error){if(error.code!=='ENOENT')throw new Error('delivery_receipts_unavailable');}
  this.prune();
 }
 // Startup only, after the engine validates/prunes subscriptions and before
 // any work starts. The callback ACK may have reached disk just before the
 // outbox commit failed. Never infer transport success from a record match,
 // parent observation, disposition or operational history.
 reconcilePending(engine){
  if(engine.store!==this.store)throw new Error('delivery_store_mismatch');
  const subs=this.store.state.subscriptions;
  if(!this.entries.length || !subs.some(s=>s.pending.length))return;
  const now=this.now(),acks=new Map();
  for(const r of this.entries)if(r.proof==='callback_acknowledged' && Date.parse(r.confirmedAt)+DELIVERY_RECEIPT_TTL>now)acks.set(r.eventId,r);
  const settled=new Set();
  for(const sub of subs)for(const item of sub.pending){
   const r=acks.get(item.event.eventId);if(!r)continue;
   const expected=deliveryReceipt(sub,item.event,r.confirmedAt);
   // Legacy receipts omit the optional name. The validated subscription ID
   // already binds owner, callback, name and scope. Never ignore a stored name.
   if(r.eventName===undefined)delete expected.eventName;
   if(Date.parse(r.confirmedAt)>now || !isDeepStrictEqual(r,expected))
    throw new EventError(-32015,'delivery_receipt_invalid');
   settled.add(item);
  }
  if(!settled.size)return;
  for(const sub of subs)sub.pending=sub.pending.filter(item=>!settled.has(item));
  engine.persist();
 }
 prune(keep){
  // Only the time bound is reusable. Always run explicit predicates, and
  // invalidate on every publication, including an out-of-order insertion.
  if(keep===undefined && this.now()<this.#pruneAt)return;
  let next=Infinity;
  const entries=this.entries.filter(r=>{
   const expiry=Date.parse(r.confirmedAt)+DELIVERY_RECEIPT_TTL;
   if(!(expiry>this.now()) || (keep!==undefined && !keep(r)))return false;
   next=Math.min(next,expiry);return true;
  });
  if(entries.length!==this.entries.length)this.#commit(entries,{pruneOnly:true});
  this.#pruneAt=next;
 }
 find(eventId){this.prune();return structuredClone(this.entries.find(r=>r.eventId===eventId)??null);}
 recent({source,since,limit=20}={},keep=()=>true){
  const sinceAt=since===undefined?null:filterTime(since);
  if(!Number.isSafeInteger(limit) || limit<1 || limit>20 || source!==undefined && !catalog.RECEIPT_SOURCES.includes(source) || since!==undefined && sinceAt===null)throw new EventError(-32602,'invalid_tool_arguments');
  this.prune();
  return structuredClone(this.entries.filter(r=>keep(r) && (source===undefined || r.source===source) && (sinceAt===null || Date.parse(r.confirmedAt)>=sinceAt)).slice(-limit).reverse());
 }
 retain(receipt){
  if(!validDeliveryReceipt(receipt,catalog) || Date.parse(receipt.confirmedAt)>this.now())throw new EventError(-32015,'delivery_receipt_invalid');
  const existing=this.entries.find(r=>r.eventId===receipt.eventId);
  if(existing){
   if(receiptFields(receipt).filter(k=>!['confirmedAt','proof'].includes(k) && !(k==='eventName' && existing[k]===undefined)).some(k=>existing[k]!==receipt[k]))throw new EventError(-32015,'delivery_receipt_invalid');
   // Upgrade only when an exact callback actually succeeded. Preserve the
   // original confirmation time (and TTL), identity and any ledger binding.
   const promote=existing.proof==='parent_callback_observed' && receipt.proof==='callback_acknowledged';
   const name=existing.eventName===undefined && receipt.eventName!==undefined;
   if(promote || name)this.#commit(this.entries.map(r=>r===existing?
    {...r,...(name?{eventName:receipt.eventName}:{}),...(promote?{proof:receipt.proof}:{})}:r));
   return;
  }
  const entries=[...this.entries.filter(r=>Date.parse(r.confirmedAt)+DELIVERY_RECEIPT_TTL>this.now()),structuredClone(receipt)]
   .sort((a,b)=>a.confirmedAt.localeCompare(b.confirmedAt)).slice(-MAX_RECEIPTS);
  this.#commit(entries);
 }
 assertWritable(){
  // A rename may have succeeded even if directory fsync failed. Pruning
  // with the old in-memory entries would erase a recoverable ACK.
  if(this.#uncertain||this.store.continuity?.pendingTemp)throw new EventError(-32015,'storage_uncertain_restart_required');
  this.store.lease.assertHeld();
 }
 #commit(entries,{pruneOnly=false}={}){
  this.assertWritable();
  const encoded=JSON.stringify({schema:1,entries});
  if(Buffer.byteLength(encoded)>MAX_BYTES)throw new EventError(-32015,'delivery_receipt_budget_exceeded');
  // A killed writer's temporary file must never prevent the next ACK receipt.
  // Only this commit's unique temporary file belongs to its failure cleanup.
  const temporary=this.path+'.'+randomUUID()+'.tmp';let created=false;
  try{
   const fd=openSync(temporary,'wx',0o600);created=true;
   try{writeFileSync(fd,encoded);fsyncSync(fd);}finally{closeSync(fd);}
   this.store.lease.assertHeld();
   // Pruning only removes previously known entries. Repeating it cannot
   // erase an unseen newer ACK because assertWritable fenced prior uncertainty.
   this.#uncertain=!pruneOnly;
   if(this.store.continuity)this.store.continuity.publish(this.path,temporary,encoded);
   else renameSync(temporary,this.path);
   created=false;
  }catch(error){
   // If this attempt's unique temp still exists, rename never consumed it.
   // Otherwise keep the fence until a fresh load settles the outcome.
   if(created&&this.store.continuity?.pendingTemp!==temporary)try{unlinkSync(temporary);this.#uncertain=false;}catch{}
   throw error;
  }
  const directory=openSync(this.store.directory,'r');try{fsyncSync(directory);}finally{closeSync(directory);}
  this.entries=entries;this.#pruneAt=-Infinity;this.#uncertain=false;
 }
}

function deliveryReceipt(sub,event,confirmedAt,proof='callback_acknowledged'){
 let extra;
 try{extra=catalog.receiptRules(event.data.source)?.fromEvent(sub,event)??{};}catch{throw new EventError(-32015,'delivery_receipt_invalid');}
 return{eventId:event.eventId,subscriptionId:sub.id,generation:sub.generation,source:event.data.source,scope:scopeForReceipt(sub,event),eventName:event.name,
  ...extra,
  recordId:event.data.record_id,version:event.data.version,changeType:event.data.change_type,observedAt:event.timestamp,confirmedAt,proof};
}

 return{DeliveredEvents,deliveryReceipt,validDeliveryReceipt:receipt=>validDeliveryReceipt(receipt,catalog),DATE_TIME_FILTER_PATTERN,DELIVERY_RECEIPT_TTL};
}
