import {openSync,closeSync,readFileSync,writeFileSync,renameSync,unlinkSync,fsyncSync,fstatSync,constants} from 'node:fs';
import {join} from 'node:path';
import {hash,randomUUID} from 'node:crypto';
import {digest,fileDigest} from './hash.mjs';
import {EventError} from './webhook.mjs';

// Process-local integrity check over the exact file bytes. The persisted
// record keys and completion hashes continue to use the JSON digest.
const fingerprint=raw=>hash('sha256',raw);
export const DISPOSITION_CONTRACT='events.dispositions.v1';
export const SUPPRESSION_REASONS=['policy_suppressed','duplicate_version','stale_version','out_of_order'];
export const CONSUMER_GAP_REASONS=['content_unavailable','record_unavailable','consumer_interrupted','order_uncertain','effect_outcome_unknown'];
const GAP_REASONS=[...CONSUMER_GAP_REASONS,'receipt_unavailable','disposition_unrecorded','effect_intent_pending','classification_pending','claim_interrupted'];
export function createDispositionModule({catalog,receiptApi,identityFields=[],suppressionReasons=SUPPRESSION_REASONS}){
 if(!catalog || !Array.isArray(catalog.RECEIPT_SOURCES) || typeof catalog.receiptRules!=='function' || typeof receiptApi?.validDeliveryReceipt!=='function' || !Number.isFinite(receiptApi.DELIVERY_RECEIPT_TTL) || !Array.isArray(identityFields) || identityFields.some(field=>typeof field!=='string') || !Array.isArray(suppressionReasons) || suppressionReasons.some(reason=>typeof reason!=='string'))throw new TypeError('disposition_dependencies_required');
 const DELIVERY_RECEIPT_TTL=receiptApi.DELIVERY_RECEIPT_TTL;
 const SOURCES=catalog.RECEIPT_SOURCES;
 const hostIdentityFields=[...identityFields];
 const hostSuppressionReasons=[...suppressionReasons];
 const extraFields=source=>catalog.receiptRules(source)?.fields??[];
 const bindingFields=r=>['event_id','subscription_id','generation','source','scope','record_id','version',...[...new Set(extraFields(r?.source).map(snake))].filter(key=>r?.[key]!==undefined)];
 function dispositionReceiptBinding(r){return{event_id:r.eventId,subscription_id:r.subscriptionId,generation:r.generation,source:r.source,scope:r.scope,record_id:r.recordId,version:r.version,...Object.fromEntries(extraFields(r.source).filter(key=>r[key]!==undefined).map(key=>[snake(key),r[key]]))};}
 function validBinding(r){return keys(r,bindingFields(r)) && EVENT(r.event_id) && ['subscription_id','generation','scope','record_id'].every(k=>ID(r[k])) && SOURCES.includes(r.source) && HASH(r.version) && [...new Set(extraFields(r.source).map(snake))].every(key=>r[key]===undefined||ID(r[key]));}
const MAX_ENTRIES=1000,MAX_OPERATIONS=8,MAX_BYTES=4*1024*1024,LEASE_MS=60000;
const ID=value=>typeof value==='string' && /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/.test(value);
const HASH=value=>typeof value==='string' && /^[a-f0-9]{64}$/.test(value);
const EVENT=value=>typeof value==='string' && /^evt_[a-f0-9]{64}$/.test(value);
const OP=value=>typeof value==='string' && /^op_[a-f0-9]{32,64}$/.test(value);
const TOKEN=value=>typeof value==='string' && /^clm_[a-f0-9]{32}$/.test(value);
const keys=(value,expected)=>value && typeof value==='object' && !Array.isArray(value) && Object.keys(value).sort().join(',')===[...expected].sort().join(',');
const integer=value=>Number.isSafeInteger(value) && value>=0 && value<=8640000000000000;
const failure=reason=>new EventError(-32015,'disposition_'+reason);
const gap=reason=>({classification:'unresolved_gap',reason});
const suppressed=reason=>({classification:'suppressed',reason});
const callerUnknownNotification=o=>o.intent==='notify' && o.closedBy==='consumer' && o.disposition.classification==='unresolved_gap' && CONSUMER_GAP_REASONS.includes(o.disposition.reason);
// Include the original completed representation until startup/sweep upgrades
// it. Neither a caller's gap label nor an old encoding can authorize a resend.
const unknownNotification=o=>o.intent==='notify' && (o.state==='unknown' || callerUnknownNotification(o));
const snake=key=>key.replace(/[A-Z]/g,letter=>'_'+letter.toLowerCase());
function disposition(value,{saved=false}={}){
 if(keys(value,['classification']) && value.classification==='digest_pending')return{classification:'digest_pending'};
 if(keys(value,['classification','reason']) && value.classification==='suppressed' && hostSuppressionReasons.includes(value.reason))return suppressed(value.reason);
 if(keys(value,['classification','reason']) && value.classification==='unresolved_gap' && (saved?GAP_REASONS:CONSUMER_GAP_REASONS).includes(value.reason))return gap(value.reason);
 if(keys(value,['classification','evidence']) && value.classification==='notified' && keys(value.evidence,['kind','reference']) &&
    value.evidence.kind==='caller_attested_private_notification' && typeof value.evidence.reference==='string' && /^att_[a-f0-9]{32,64}$/.test(value.evidence.reference))return{classification:'notified',evidence:{kind:value.evidence.kind,reference:value.evidence.reference}};
 throw new EventError(-32602,'invalid_disposition_arguments');
}
const closedReasons=['consumer','stale_version','out_of_order','record_unavailable','duplicate_version','order_uncertain','effect_conflict','expired','restart','clock_regressed','version_changed','access_changed'];
const operationFields=['operationId','intent','fence','claimToken','authorizationEpoch','claimedAt','expiresAt','state','disposition','closedBy','completedAt','completionHash'];

// Optional metadata authority, protected by the existing EventStore writer
// lease. It never saves EventStore state, reads a source, or performs an effect.
// Failure latches unavailable for this process; corrupt files are preserved.
class DispositionLedger {
 #sweepAt=0;
 constructor(engine,receipts,{now=engine.now}={}){
  this.engine=engine;this.store=engine.store;this.receipts=receipts;this.now=now;
  this.path=join(this.store.directory,'event-dispositions.json');
  this.binding=digest([DISPOSITION_CONTRACT,engine.owner,this.store.state.binding]);
  this.available=true;this.fingerprint=null;
  this.data={schema:1,binding:this.binding,nextFence:1,lastObservedAt:this.now(),entries:[]};
  try{
   const raw=this.readDisk(true);
   if(raw!==null){this.data=JSON.parse(new TextDecoder('utf-8',{fatal:true,ignoreBOM:true}).decode(raw));this.validate();this.fingerprint=fingerprint(raw);}
   // A previous process may have sent the effect before dying. Its claims are
   // fenced off even if their wall-clock lease has not expired yet.
   this.sweep(true);
  }catch{this.available=false;}
 }
 recordKey(r){const extras=extraFields(r.source);const identity=hostIdentityFields.map(key=>r[key]??null);const additional=extras.filter(key=>!hostIdentityFields.includes(key)).sort().map(key=>[key,r[key]??null]);return digest([this.engine.owner,r.source,r.scope,...identity,r.recordId,...additional]);}
 validate(){
  const d=this.data;
  if(!keys(d,['schema','binding','nextFence','lastObservedAt','entries']) || d.schema!==1 || d.binding!==this.binding || !Number.isSafeInteger(d.nextFence) || d.nextFence<1 || !integer(d.lastObservedAt) || !Array.isArray(d.entries) || d.entries.length>MAX_ENTRIES)throw Error();
  const events=new Set(),operations=new Set(),fences=new Set();
  for(const e of d.entries){
   if(!keys(e,['receipt','recordKey','operations']) || !receiptApi.validDeliveryReceipt(e.receipt) || !EVENT(e.receipt.eventId) || events.has(e.receipt.eventId) || e.recordKey!==this.recordKey(e.receipt) || !Array.isArray(e.operations) || !e.operations.length || e.operations.length>MAX_OPERATIONS)throw Error();
   events.add(e.receipt.eventId);
   for(const o of e.operations){
    if(!keys(o,operationFields) || !OP(o.operationId) || operations.has(o.operationId) || !['notify','classify'].includes(o.intent) || !Number.isSafeInteger(o.fence) || o.fence<1 || o.fence>=d.nextFence || fences.has(o.fence) || !TOKEN(o.claimToken) || !Number.isSafeInteger(o.authorizationEpoch) || o.authorizationEpoch<0 || !integer(o.claimedAt) || !integer(o.expiresAt) || o.expiresAt-o.claimedAt<1000 || o.expiresAt-o.claimedAt>300000 || o.claimedAt>d.lastObservedAt || !['claimed','completed','unknown'].includes(o.state))throw Error();
    operations.add(o.operationId);fences.add(o.fence);disposition(o.disposition,{saved:true});
    if(o.state==='claimed'){
     if(o.closedBy!==null || o.completedAt!==null || o.completionHash!==null || JSON.stringify(o.disposition)!==JSON.stringify(gap(o.intent==='notify'?'effect_intent_pending':'classification_pending')))throw Error();
    }else{
     if(!closedReasons.includes(o.closedBy) || !integer(o.completedAt) || o.completedAt<o.claimedAt || o.completedAt>d.lastObservedAt)throw Error();
     if(o.closedBy==='consumer'){
      if(o.state!=='completed' && !callerUnknownNotification(o) || o.completionHash!==digest(disposition(o.disposition)))throw Error();
     }else if(o.completionHash!==null)throw Error();
     if(o.state==='unknown' && (o.closedBy==='consumer'?!callerUnknownNotification(o):o.disposition.classification!=='unresolved_gap' || o.disposition.reason!==(o.intent==='notify'?'effect_outcome_unknown':'claim_interrupted')))throw Error();
     if(o.disposition.classification==='notified' && (o.intent!=='notify' || o.closedBy!=='consumer' || !HASH(o.completionHash)))throw Error();
    }
   }
   if(e.operations.filter(o=>o.state==='claimed').length>1)throw Error();
  }
 }
 readDisk(load=false){
  this.store.check(this.store.directory,true);
  try{
   this.store.check(this.path);
   const fd=openSync(this.path,constants.O_RDONLY|constants.O_NOFOLLOW);
   try{
    const info=fstatSync(fd);
    if(!info.isFile() || info.size>MAX_BYTES || info.mode&0o077 || process.getuid && info.uid!==process.getuid())throw Error();
    return load?readFileSync(fd):fileDigest(fd,info.size);
   }finally{closeSync(fd);}
  }catch(error){if(error.code==='ENOENT')return null;throw error;}
 }
 ensure(){
  if(!this.available)throw failure('storage_unavailable');
  try{
   this.store.lease.assertHeld();
   if(this.readDisk()!==this.fingerprint)throw Error();
  }catch{this.available=false;throw failure('storage_unavailable');}
 }
 commit(data){
  this.ensure();
  let temporary,created=false;
  try{
   const raw=JSON.stringify(data);
   if(Buffer.byteLength(raw)>MAX_BYTES)throw Error();
   temporary=this.path+'.'+randomUUID()+'.tmp';
   const fd=openSync(temporary,'wx',0o600);created=true;
   try{writeFileSync(fd,raw);fsyncSync(fd);}finally{closeSync(fd);}
   this.store.lease.assertHeld();renameSync(temporary,this.path);created=false;
   const dir=openSync(this.store.directory,'r');try{fsyncSync(dir);}finally{closeSync(dir);}
   this.data=data;this.fingerprint=fingerprint(raw);this.#sweepAt=0;
  }catch{this.available=false;throw failure('storage_unavailable');}
  finally{if(created)try{unlinkSync(temporary);}catch{}}
 }
 closeClaim(o,by,at){
  o.state='unknown';o.closedBy=by;o.completedAt=at;
  o.disposition=gap(o.intent==='notify'?'effect_outcome_unknown':'claim_interrupted');
 }
 sweep(restart=false){
  this.ensure();
  const now=this.now(),at=Math.max(now,this.data.lastObservedAt);
  const interrupt=restart?'restart':now<this.data.lastObservedAt?'clock_regressed':null;
  if(!interrupt && now<this.#sweepAt)return;
  const interrupted=o=>o.state==='claimed' && (interrupt!==null || now>=o.expiresAt);
  const legacy=o=>o.state==='completed' && callerUnknownNotification(o);
  // Never evict unresolved gaps, unknown effects or pending digests.
  const keep=e=>Date.parse(e.receipt.confirmedAt)+DELIVERY_RECEIPT_TTL>now ||
    e.operations.some(o=>o.state==='unknown' || ['unresolved_gap','digest_pending'].includes(o.disposition.classification));
  // After the lease and disk check, copy only when this sweep needs a commit.
  // Re-evaluate retention after fencing claims, using the same clock sample.
  // One deadline for this exact committed ledger. Never skip disk,
  // authority, restart or clock-regression checks.
  let next=Infinity;
  for(const e of this.data.entries){
   const expires=Date.parse(e.receipt.confirmedAt)+DELIVERY_RECEIPT_TTL;
   if(expires>now)next=Math.min(next,expires);
   else if(!keep(e)){next=0;break;}
   for(const o of e.operations){
    if(legacy(o)||interrupted(o)){next=0;break;}
    if(o.state==='claimed')next=Math.min(next,o.expiresAt);
   }
   if(!next)break;
  }
  if(next){this.#sweepAt=next;return;}
  const data=structuredClone(this.data);
  for(const e of data.entries)for(const o of e.operations){
   if(legacy(o))o.state='unknown';
   if(interrupted(o))this.closeClaim(o,interrupt??'expired',at);
  }
  data.entries=data.entries.filter(keep);
  data.lastObservedAt=at;this.commit(data);
 }
 authority(binding){
  this.engine.checkSession();
  const r=this.receipts.find(binding.event_id);
  if(!r)return{gap:gap('receipt_unavailable')};
  const expected=dispositionReceiptBinding(r);
  if(!keys(binding,Object.keys(expected)) || Object.keys(expected).some(k=>binding[k]!==expected[k]))throw new EventError(-32012,'disposition_receipt_identity_mismatch');
  const {sub,access}=this.subscriptionAuthority(r);
  let obsolete;
  if(Date.parse(r.confirmedAt)>this.now())obsolete=gap('order_uncertain');
  else if(!Object.hasOwn(sub.records,r.recordId))obsolete=gap('record_unavailable');
  else if(sub.records[r.recordId]!==r.version)obsolete=suppressed('stale_version');
  else if(!catalog.receiptRules(r.source)?.bound(r,sub))obsolete=gap('record_unavailable');
  return{receipt:r,epoch:access.epoch,obsolete};
 }
 subscriptionAuthority(r){
  const source=this.engine.sources.get(r.source),sub=this.store.state.subscriptions.find(s=>s.id===r.subscriptionId && s.generation===r.generation && s.expires>this.now());
  if(!source?.scopes.includes(r.scope) || !sub || sub.owner!==this.engine.owner || sub.source!==r.source || sub.scope!==r.scope || sub.blocked || sub.baselinePending)throw new EventError(-32012,'disposition_subscription_inactive');
  const access=this.store.state.access[digest([r.source,r.scope])];
  if(access?.status==='denied')throw new EventError(-32012,'disposition_access_denied');
  if(access?.status!=='authorized')throw failure('access_unavailable');
  return{sub,access};
 }
 ordering(r,excludeOperationId){
  const key=this.recordKey(r);
  const others=this.receipts.entries.filter(other=>other.eventId!==r.eventId &&
   other.source===r.source && other.scope===r.scope && other.recordId===r.recordId && this.recordKey(other)===key);
  for(const e of this.data.entries)if(e.receipt.eventId!==r.eventId && e.recordKey===key)others.push(e.receipt);
  if(others.some(other=>other.observedAt>r.observedAt))return suppressed('out_of_order');
  if(others.some(other=>other.observedAt===r.observedAt && other.version!==r.version))return gap('order_uncertain');
  const ops=this.data.entries.filter(e=>e.recordKey===key && e.receipt.version===r.version).flatMap(e=>e.operations).filter(o=>o.operationId!==excludeOperationId);
  if(ops.some(o=>o.disposition.classification==='notified'))return suppressed('duplicate_version');
  if(ops.some(o=>o.intent==='notify' && o.state==='claimed' || unknownNotification(o)))return gap('effect_outcome_unknown');
  return null;
 }
 projection(o){
  return{operation_id:o.operationId,intent:o.intent,fence:o.fence,claim_token:o.claimToken,state:o.state,claimed_at:new Date(o.claimedAt).toISOString(),claim_expires_at:new Date(o.expiresAt).toISOString(),
   disposition:structuredClone(o.disposition),closed_by:o.closedBy,notification_evidence:o.disposition.classification==='notified'?'caller_attested_not_service_verified':null};
 }
 result(e,o){return{contract:DISPOSITION_CONTRACT,event_id:e.receipt.eventId,...this.projection(o)};}
 #previous(id){
  for(const e of this.data.entries)for(const o of e.operations)if(o.operationId===id)return{e,o};
 }
 // A claim transition owns one row. Share the others without mutating
 // the current snapshot, including if the durable publication fails.
 #edit(eventId){
  const entries=this.data.entries.slice(),index=entries.findIndex(e=>e.receipt.eventId===eventId);
  if(index!==-1)entries[index]=structuredClone(entries[index]);
  return{data:{...this.data,entries},entry:entries[index]};
 }
 claim(args){
  if(!keys(args,['receipt','operation_id','intent',...(args?.lease_ms!==undefined?['lease_ms']:[])]) || !validBinding(args.receipt) || !OP(args.operation_id) || !['notify','classify'].includes(args.intent) || args.lease_ms!==undefined && (!Number.isSafeInteger(args.lease_ms) || args.lease_ms<1000 || args.lease_ms>300000))throw new EventError(-32602,'invalid_disposition_arguments');
  this.sweep();
  const authority=this.authority(args.receipt);
  if(authority.gap)return{contract:DISPOSITION_CONTRACT,event_id:args.receipt.event_id,recorded:false,disposition:authority.gap};
  const r=authority.receipt;
  const prior=this.#previous(args.operation_id);
  if(prior){
   if(prior.e.receipt.eventId!==r.eventId || prior.o.intent!==args.intent || prior.o.expiresAt-prior.o.claimedAt!==(args.lease_ms??LEASE_MS))throw failure('operation_conflict');
   const blocker=authority.obsolete??(prior.o.state==='claimed'?this.ordering(r,prior.o.operationId):null);
   if(prior.o.state==='claimed' && (blocker || authority.epoch!==prior.o.authorizationEpoch)){
    this.invalidate(prior.e,prior.o,authority.epoch!==prior.o.authorizationEpoch?'access_changed':blocker?.reason==='order_uncertain'?'order_uncertain':'version_changed');return this.claim(args);
   }
   return this.result(prior.e,prior.o);
  }
  if(this.now()<this.data.lastObservedAt)throw failure('clock_regressed');
  let {data,entry:e}=this.#edit(r.eventId);
  if(e?.operations.some(o=>o.state==='claimed'))throw failure('claim_in_progress');
  if(data.entries.length>=MAX_ENTRIES && !e || e?.operations.length>=MAX_OPERATIONS || data.nextFence>=Number.MAX_SAFE_INTEGER)throw failure('budget_exhausted');
  const automatic=authority.obsolete??this.ordering(r);
  if(!e){e={receipt:structuredClone(r),recordKey:this.recordKey(r),operations:[]};data.entries.push(e);}
  const at=this.now(),o={operationId:args.operation_id,intent:args.intent,fence:data.nextFence++,claimToken:'clm_'+randomUUID().replaceAll('-',''),authorizationEpoch:authority.epoch,claimedAt:at,expiresAt:at+(args.lease_ms??LEASE_MS),state:automatic?'completed':'claimed',
   disposition:automatic??gap(args.intent==='notify'?'effect_intent_pending':'classification_pending'),closedBy:automatic?(automatic.reason==='effect_outcome_unknown'?'effect_conflict':automatic.reason):null,completedAt:automatic?at:null,completionHash:null};
  e.operations.push(o);data.lastObservedAt=at;this.commit(data);return this.result(e,o);
 }
 complete(args){
  if(!keys(args,['receipt','operation_id','fence','claim_token','disposition']) || !validBinding(args.receipt) || !OP(args.operation_id) || !Number.isSafeInteger(args.fence) || args.fence<1 || !TOKEN(args.claim_token))throw new EventError(-32602,'invalid_disposition_arguments');
  const outcome=disposition(args.disposition);this.sweep();
  const e=this.data.entries.find(e=>e.receipt.eventId===args.receipt.event_id),o=e?.operations.find(o=>o.operationId===args.operation_id);
  if(!o || o.fence!==args.fence || o.claimToken!==args.claim_token)throw failure('claim_fenced');
  let authority;
  try{authority=this.authority(args.receipt);}catch(error){
   if(o.state==='claimed')this.invalidate(e,o,'access_changed');throw error;
  }
  if(authority.gap)return{contract:DISPOSITION_CONTRACT,event_id:args.receipt.event_id,recorded:false,disposition:authority.gap};
  const hash=digest(outcome);
  if(o.closedBy==='consumer' && o.completionHash===hash)return this.result(e,o);
  if(o.state!=='claimed')throw failure(o.completionHash!==null?'completion_conflict':o.state==='unknown'?'claim_fenced':'completion_conflict');
  const blocker=authority.obsolete??this.ordering(authority.receipt,o.operationId);
  if(authority.epoch!==o.authorizationEpoch || blocker){
   this.invalidate(e,o,authority.epoch!==o.authorizationEpoch?'access_changed':blocker?.reason==='order_uncertain'?'order_uncertain':'version_changed');throw failure('stale_completion');
  }
  if(outcome.classification==='notified' && o.intent!=='notify')throw failure('notification_claim_required');
  const {data,entry}=this.#edit(e.receipt.eventId),operation=entry.operations.find(v=>v.operationId===o.operationId);
  operation.state=o.intent==='notify' && outcome.classification==='unresolved_gap'?'unknown':'completed';operation.disposition=outcome;operation.completionHash=hash;operation.closedBy='consumer';operation.completedAt=this.now();data.lastObservedAt=this.now();
  this.commit(data);return this.result(entry,operation);
 }
 invalidate(e,o,reason){
  const {data,entry}=this.#edit(e.receipt.eventId),operation=entry.operations.find(v=>v.operationId===o.operationId);
  data.lastObservedAt=Math.max(this.now(),data.lastObservedAt);this.closeClaim(operation,reason,data.lastObservedAt);this.commit(data);
 }
 read(args){
  if(!keys(args,['receipts']) || !Array.isArray(args.receipts) || !args.receipts.length || args.receipts.length>20 || args.receipts.some(r=>!validBinding(r)) || new Set(args.receipts.map(r=>r.event_id)).size!==args.receipts.length)throw new EventError(-32602,'invalid_disposition_arguments');
  this.sweep();
  return{contract:DISPOSITION_CONTRACT,dispositions:args.receipts.map(binding=>{
   const a=this.authority(binding);
   if(a.gap)return{event_id:binding.event_id,recorded:false,disposition:a.gap};
   const e=this.data.entries.find(e=>e.receipt.eventId===binding.event_id);
   const final=e?.operations.findLast(o=>o.disposition.classification==='notified')??e?.operations.at(-1);
   return{event_id:binding.event_id,recorded:!!e,disposition:structuredClone(final?.disposition??a.obsolete??gap('disposition_unrecorded')),operations:e?e.operations.map(o=>this.projection(o)):[]};
  })};
 }
 status(){
  try{this.sweep();}catch{}
  if(!this.available)return{contract:DISPOSITION_CONTRACT,storage:'unavailable',new_effect_claims:'blocked',retained_receipts_without_disposition:null,counts_scope:'recorded_ledger_entries',notification_evidence:'caller_attested_not_service_verified'};
  const counts={notified:0,digest_pending:0,suppressed:0,unresolved_gap:0},recorded=new Set();
  let active=0,unknown=0,operationCapacity=0;
  for(const e of this.data.entries){
   const final=e.operations.findLast(o=>o.disposition.classification==='notified')??e.operations.at(-1);counts[final.disposition.classification]++;
   for(const o of e.operations){if(o.state==='claimed')active++;if(unknownNotification(o))unknown++;}
   if(e.operations.length>=MAX_OPERATIONS)operationCapacity++;
   recorded.add(e.receipt.eventId);
  }
  const at=this.now(),session=this.store.state.session;
  const unrecorded=this.engine.paused || this.engine.storageFault || session.ended || session.expiresAt!==null && session.expiresAt<=at?0:this.receipts.entries.filter(r=>{
   if(recorded.has(r.eventId) || Date.parse(r.confirmedAt)>at || Date.parse(r.confirmedAt)+DELIVERY_RECEIPT_TTL<=at)return false;
   try{this.subscriptionAuthority(r);return true;}catch{return false;}
  }).length;
  return{contract:DISPOSITION_CONTRACT,storage:'available',new_effect_claims:this.now()<this.data.lastObservedAt?'clock_regressed':this.data.entries.length>=MAX_ENTRIES?'capacity_limited':'available',entries:this.data.entries.length,operation_capacity_blocked_entries:operationCapacity,counts,counts_scope:'recorded_ledger_entries',retained_receipts_without_disposition:unrecorded,active_claims:active,unknown_notification_effects:unknown,notification_evidence:'caller_attested_not_service_verified'};
 }
}

 return{DispositionLedger,dispositionReceiptBinding};
}
