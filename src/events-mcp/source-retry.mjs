import {closeSync,constants,fsyncSync,fstatSync,lstatSync,openSync,readFileSync,renameSync,unlinkSync,writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {randomUUID} from 'node:crypto';
import {digest} from './hash.mjs';
import {EventError} from './webhook.mjs';

const HASH=/^[a-f0-9]{64}$/,OP=/^retry_[a-f0-9]{32}$/,ID=/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/;
const keys=(o,k)=>o&&typeof o==='object'&&!Array.isArray(o)&&Object.keys(o).sort().join(',')===[...k].sort().join(',');
const fail=reason=>new EventError(-32015,'source_retry_'+reason);
export const RETRY_REQUEST='source-retry-request.json',RETRY_JOURNAL='source-retry-operations.json';

// Bind an operator request to the exact failed source/scope, generations,
// checkpoint and version set. Never print those private identities or state.
export function failureFingerprint(state,source,scope){
 const subs=state.subscriptions.filter(s=>s.source===source&&s.scope===scope).sort((a,b)=>a.id.localeCompare(b.id));
 return digest(['source-retry-v1',state.binding,source,scope,subs.map(s=>[s.id,s.generation,s.blocked===true,s.baselinePending,s.failures,s.readRetryAt??null,s.lastFailure??null,s.lastSuccessfulScanAt??null,s.checkpoint,s.records])]);
}
export function validateRetryRequest(r,now){
 if(!keys(r,['operation_id','source','scope','failure_fingerprint','expires_at'])||!OP.test(r.operation_id)||!/^[a-z][a-z0-9-]{0,31}$/.test(r.source)||!ID.test(r.scope)||!HASH.test(r.failure_fingerprint)||!Number.isSafeInteger(r.expires_at))throw fail('invalid_request');
 if(r.expires_at<=now||r.expires_at>now+300000)throw fail('request_expired');
}
export function retryTarget(engine,r){
 validateRetryRequest(r,engine.now());engine.checkSession();
 if(engine.scansQuiesced)throw fail('quiesced');
 if(engine.deferScans())throw fail('busy');
 const source=engine.sources.get(r.source);
 if(!source||!source.scopes.includes(r.scope))throw fail('scope_mismatch');
 const subs=engine.store.state.subscriptions.filter(s=>s.source===r.source&&s.scope===r.scope);
 if(!subs.length||subs.some(s=>s.expires<=engine.now()))throw fail('subscription_expired');
 if(subs.some(s=>s.blocked)||engine.store.state.access[digest([r.source,r.scope])]?.status==='denied')throw fail('denied');
 if(subs.some(s=>s.baselinePending)||!subs.some(s=>s.failures>0&&engine.profile.diagnostics.validScanFailure(s.lastFailure)))throw fail('not_failed');
 if(failureFingerprint(engine.store.state,r.source,r.scope)!==r.failure_fingerprint)throw fail('stale_failure');
 return subs;
}

export function readRetryFile(path,maxBytes=262144){
 const fd=openSync(path,constants.O_RDONLY|constants.O_NOFOLLOW);
 try{const s=fstatSync(fd);if(!s.isFile()||s.nlink!==1||s.size>maxBytes||s.mode&0o077||s.uid!==process.getuid())throw fail('unsafe_file');return JSON.parse(readFileSync(fd,'utf8'));}
 finally{closeSync(fd);}
}
function syncDirectory(root){const fd=openSync(root,'r');try{fsyncSync(fd);}finally{closeSync(fd);}}
export function privateRetryDirectory(root){
 const s=lstatSync(root);if(!s.isDirectory()||s.isSymbolicLink()||s.uid!==process.getuid()||s.mode&0o077)throw fail('unsafe_directory');
}
export function submitRetry(root,request,now=Date.now()){
 privateRetryDirectory(root);validateRetryRequest(request,now);
 let journal;try{journal=readRetryFile(join(root,RETRY_JOURNAL));validateJournal(journal,journal.binding);}catch(e){if(e.code!=='ENOENT')throw e;}
 const saved=journal?.entries?.find(e=>e.operation_id===request.operation_id);
 if(saved){if(saved.request_hash!==digest(request))throw fail('operation_conflict');return{...saved,duplicate:true};}
 const path=join(root,RETRY_REQUEST);let fd;
 try{fd=openSync(path,'wx',0o600);}catch(e){
  if(e.code!=='EEXIST')throw e;
  if(digest(readRetryFile(path))===digest(request))return{operation_id:request.operation_id,state:'pending',duplicate:true};
  throw fail('request_pending');
 }
 try{writeFileSync(fd,JSON.stringify(request)+'\n');fsyncSync(fd);}finally{closeSync(fd);}
 syncDirectory(root);return{operation_id:request.operation_id,state:'pending',duplicate:false};
}
const states=['started','committed','failed','not_committed','rejected','unknown'];
function validateJournal(j,binding){
 if(!keys(j,['schema','binding','entries'])||j.schema!==1||!HASH.test(j.binding)||j.binding!==binding||!Array.isArray(j.entries)||j.entries.length>128)throw fail('invalid_journal');
 const ops=new Set();for(const e of j.entries){
  if(!keys(e,['operation_id','request_hash','failure_fingerprint','state','started_at','finished_at','reason'])||!OP.test(e.operation_id)||ops.has(e.operation_id)||!HASH.test(e.request_hash)||!HASH.test(e.failure_fingerprint)||!states.includes(e.state)||!(e.started_at===null||Number.isSafeInteger(e.started_at))||!(e.finished_at===null||Number.isSafeInteger(e.finished_at))||!(e.reason===null||/^[a-z][a-z_]{0,80}$/.test(e.reason)))throw fail('invalid_journal');
  if(e.state==='started'&&(e.started_at===null||e.finished_at!==null)||e.state!=='started'&&e.finished_at===null)throw fail('invalid_journal');ops.add(e.operation_id);
 }
}
export function readRetryReceipt(root,operation){
 if(!OP.test(operation))throw fail('invalid_request');
 const journal=readRetryFile(join(root,RETRY_JOURNAL));validateJournal(journal,journal.binding);
 return journal.entries.find(e=>e.operation_id===operation)??{operation_id:operation,state:'not_recorded'};
}
const safeReason=e=>e instanceof EventError&&/^source_retry_[a-z_]{1,60}$/.test(e.data?.reason)?e.data.reason:'source_retry_not_committed';

// A local request is consumed only by the existing runtime/writer. The journal
// commits intent BEFORE any authorization/read. Interrupted intents never run
// again, even when a client loses a response or an older runtime is rolled back.
export class SourceRetryControl{
 constructor(engine){
  this.engine=engine;this.root=engine.store.directory;this.path=join(this.root,RETRY_JOURNAL);this.available=true;this.inflight=null;this.fingerprint=null;
  this.data={schema:1,binding:digest(['source-retry-v1',engine.owner,engine.store.state.binding]),entries:[]};
  try{
   let saved;try{saved=readRetryFile(this.path);}catch(e){if(e.code!=='ENOENT')throw e;}
   if(saved){validateJournal(saved,this.data.binding);this.data=saved;this.fingerprint=digest(saved);}
   if(this.data.entries.some(e=>e.state==='started')){const next=structuredClone(this.data);for(const e of next.entries)if(e.state==='started'){e.state='unknown';e.finished_at=engine.now();e.reason='source_retry_interrupted';}this.commit(next);}
  }catch{this.available=false;}
 }
 commit(data){
  if(!this.available)throw fail('storage_unavailable');
  let temporary;
  try{
   this.engine.store.lease.assertHeld();privateRetryDirectory(this.root);
   let current=null;try{current=digest(readRetryFile(this.path));}catch(e){if(e.code!=='ENOENT')throw e;}
   if(current!==this.fingerprint)throw fail('journal_changed');
   temporary=this.path+'.'+randomUUID()+'.tmp';const fd=openSync(temporary,'wx',0o600);
   try{writeFileSync(fd,JSON.stringify(data)+'\n');fsyncSync(fd);}finally{closeSync(fd);}
   this.engine.store.lease.assertHeld();renameSync(temporary,this.path);temporary=null;syncDirectory(this.root);
   this.data=data;this.fingerprint=digest(data);
  }catch{this.available=false;throw fail('storage_unavailable');}
  finally{if(temporary)try{unlinkSync(temporary);}catch{}}
 }
 receipt(operation){return this.data.entries.find(e=>e.operation_id===operation);}
 process(){
  if(this.inflight)return this.inflight;
  const work=this.consume().catch(()=>({state:'unknown',reason:'source_retry_storage_unavailable'})).finally(()=>{this.inflight=null;});this.inflight=work;return work;
 }
 async consume(){
  if(!this.available)return;
  let request;try{request=readRetryFile(join(this.root,RETRY_REQUEST));}catch(e){if(e.code==='ENOENT')return;throw e;}
  const requestHash=digest(request),saved=this.receipt(request.operation_id);
  if(saved){this.removeRequest(requestHash);return saved.request_hash===requestHash?structuredClone(saved):{operation_id:request.operation_id,state:'rejected',reason:'source_retry_operation_conflict'};}
  // Invalid requests do not allocate unbounded ledger rows or perform reads.
  if(!OP.test(request.operation_id??''))throw fail('invalid_request');
  if(this.data.entries.length>=128)throw fail('capacity');
  let entry={operation_id:request.operation_id,request_hash:requestHash,failure_fingerprint:HASH.test(request.failure_fingerprint??'')?request.failure_fingerprint:'0'.repeat(64),state:'started',started_at:null,finished_at:null,reason:null};
  let started=false,result;
  try{
   if(this.data.entries.some(e=>e.failure_fingerprint===request.failure_fingerprint&&e.started_at!==null))throw fail('duplicate_failure');
   result=await this.engine.retrySource(request,()=>{
    entry.started_at=this.engine.now();this.commit({...this.data,entries:[...this.data.entries,entry]});started=true;
   });
  }catch(e){result={outcome:started?(this.engine.storageFault?'unknown':'not_committed'):'rejected',reason:this.engine.storageFault?'source_retry_storage_uncertain':safeReason(e)};}
  if(!this.available)return{state:'unknown',reason:'source_retry_storage_unavailable'};
  entry={...entry,state:result.outcome,finished_at:this.engine.now(),reason:result.reason??null};
  this.commit({...this.data,entries:started?this.data.entries.map(e=>e.operation_id===entry.operation_id?entry:e):[...this.data.entries,entry]});
  this.removeRequest(requestHash);return structuredClone(entry);
 }
 removeRequest(expected){
  // Never unlink another operator's concurrent replacement or an unsafe file.
  const path=join(this.root,RETRY_REQUEST);if(digest(readRetryFile(path))!==expected)throw fail('request_changed');unlinkSync(path);syncDirectory(this.root);
 }
}
