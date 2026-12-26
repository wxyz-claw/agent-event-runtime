import {openSync,closeSync,readFileSync,writeFileSync,renameSync,unlinkSync,fstatSync,constants} from 'node:fs';
import {join} from 'node:path';
import {randomUUID} from 'node:crypto';
import {digest} from './hash.mjs';
import {diagnosticTime,validReaderDeadline,readerDeadlineFor,readerReasonFor} from './diagnostics.mjs';

export const HISTORY_TTL=7*86400000,HISTORY_LIMIT=300;
const MAX_BYTES=131072;
const kinds=new Set(['subscription_started','subscription_renewed','subscription_expired','subscription_removed','quiet_baseline_committed','source_paused','source_recovered','callback_pending','callback_dead','callback_gone','callback_http_acknowledged']);
function readEntries(store,path,maxBytes){
 store.check(path);
 const fd=openSync(path,constants.O_RDONLY|constants.O_NOFOLLOW);
 try{
  const info=fstatSync(fd);
  if(!info.isFile() || info.uid!==process.getuid() || info.mode&0o077 || info.size>maxBytes)throw Error('unsafe_history');
  return JSON.parse(readFileSync(fd,'utf8'));
 }finally{closeSync(fd);}
}
function writeEntries(path,entries,maxBytes){
 const encoded=JSON.stringify({schema:1,entries});
 if(Buffer.byteLength(encoded)>maxBytes)throw Error('history_too_large');
 const temporary=path+'.'+randomUUID()+'.tmp';let created=false;
 try{
  const fd=openSync(temporary,'wx',0o600);created=true;
  try{writeFileSync(fd,encoded);}finally{closeSync(fd);}
  renameSync(temporary,path);
 }finally{if(created)try{unlinkSync(temporary);}catch{}}
}
export {readEntries as readHistoryFile,writeEntries as writeHistoryFile};


export function createHistory({OPERATIONAL_SOURCES,FAILURE_REASONS},{validScanFailure},validReaderReason=()=>false){
  const validHistoryEntry=e=>e && Object.keys(e).sort().join(',')==='at,kind,source,subscription' && diagnosticTime(e.at) && kinds.has(e.kind) && OPERATIONAL_SOURCES.includes(e.source) && /^[a-f0-9]{64}$/.test(e.subscription);
  const valid=validHistoryEntry;
  // A burst of short failures can contribute hundreds of transitions per day.
  const PAUSE_TTL=14*86400000,PAUSE_LIMIT=4096,PAUSE_STATUS_LIMIT=32,PAUSE_BYTES=2*1024*1024;
  const validPause=e=>{
   if(!e)return false;
   const {stage,reason,reader_deadline,reader_reason,...base}=e;
   if(Object.hasOwn(e,'reader_reason') && (!validReaderReason(base.source,reason,reader_reason)))return false;
   if(typeof base.subscription!=='string' || !validHistoryEntry(base))return false;
   if(e.kind==='source_recovered')return stage===null && reason===null && reader_deadline===null;
   return e.kind==='source_paused' && (stage===null && reason===null || ['authorization','snapshot','checkpoint'].includes(stage) && FAILURE_REASONS.has(reason)) &&
    (reader_deadline===null || ['source_deadline_exceeded','reader_deadline_exceeded'].includes(reason) && validReaderDeadline(reader_deadline));
  };

  // Independent retention keeps lease renewals and callback traffic from
  // evicting the first failure before an operator sees it.
  class SourcePauseHistory {
   constructor(store,now){
    this.now=now;this.entries=[];this.available=true;
    try{
     this.path=join(store.directory,'source-pause-history.json');
     const data=readEntries(store,this.path,PAUSE_BYTES);
     if(data?.schema!==1 || !Array.isArray(data.entries))throw Error('invalid_pause_history');
     this.entries=data.entries.filter(validPause).slice(-PAUSE_LIMIT);
    }catch(error){if(error.code!=='ENOENT')this.available=false;}
   }
   retained(){return this.entries.filter(e=>Date.parse(e.at)+PAUSE_TTL>this.now());}
   observe(transitions){
    if(!this.available)return;
    try{
     const kept=this.retained();
     if(!transitions.length && kept.length===this.entries.length)return;
     const entries=[...kept,...transitions.filter(validPause)].slice(-PAUSE_LIMIT);
     writeEntries(this.path,entries,PAUSE_BYTES);this.entries=entries;
    }catch{this.available=false;}
   }
   status(){
    const retained=this.retained(),entries=retained.slice(-PAUSE_STATUS_LIMIT);
    return{storage:this.available?'available':'unavailable',retention_ms:PAUSE_TTL,limit:PAUSE_LIMIT,coverage:'best_effort',
     retained_entries:retained.length,omitted_entries:retained.length-entries.length,entries:structuredClone(entries)};
   }
  }
  // Never used as read authorization or delivery evidence. Only fixed categories,
  // timestamps and an opaque generation correlation token reach disk/status.
  class OperationalHistory {
   constructor(store,{now=Date.now}={}){
    this.store=store;this.now=now;this.path=null;this.entries=[];this.available=true;this.previous=this.view(store.state);
    this.pauses=new SourcePauseHistory(store,now);
    try{
     this.path=join(store.directory,'operational-history.json');
     const data=readEntries(store,this.path,MAX_BYTES);
     if(!data || Object.keys(data).sort().join(',')!=='entries,schema' || data.schema!==1 || !Array.isArray(data.entries) || data.entries.length>HISTORY_LIMIT || data.entries.some(e=>!valid(e)))throw Error();
     this.entries=data.entries;
     this.commit(this.retained());
    }catch(error){if(error.code!=='ENOENT'){this.entries=[];this.available=false;}}
   }
   view(state){
    return new Map(state.subscriptions.map(s=>[digest([s.id,s.generation]),{source:s.source,expires:s.expires,revision:s.configRevision,baseline:s.baselinePending,paused:!!s.blocked || s.failures>0,
     sourceFailed:s.failures>0,failure:s.lastFailure,
     pending:new Map(s.pending.map(p=>[digest(p.event.eventId),{attempts:p.attempts,dead:!!p.dead}])) ,gone:!!s.blocked && s.deliveryFailure==='callback_gone'}]));
   }
   retained(){return this.entries.filter(e=>Date.parse(e.at)+HISTORY_TTL>this.now()).slice(-HISTORY_LIMIT);}
   observe(state){
    // Called after the owning state commit. Failure is deliberately harmless.
    try{
     const current=this.view(state),at=new Date(this.now()).toISOString(),added=[],transitions=[];
     const add=(subscription,s,kind)=>added.push({at,source:s.source,subscription,kind});
     for(const [token,s] of current){
      const before=this.previous.get(token);
      if(!before)add(token,s,'subscription_started');
      else{
       if(before.revision!==s.revision)add(token,s,'subscription_renewed');
       if(before.baseline && !s.baseline && !s.pending.size)add(token,s,'quiet_baseline_committed');
       if(before.paused!==s.paused)add(token,s,s.paused?'source_paused':'source_recovered');
       // Delivery can block and renew independently of the source. Only a
       // committed source scan clears the engine's source failure counter.
       if(before.sourceFailed!==s.sourceFailed){
        const kind=s.sourceFailed?'source_paused':'source_recovered';
        const failure=s.sourceFailed && validScanFailure(s.failure)?s.failure:null;
        const readerReason=readerReasonFor(failure);
        transitions.push({at,source:s.source,subscription:token,kind,stage:failure?.stage??null,
         reason:failure?.reason??null,reader_deadline:readerDeadlineFor(failure),...(readerReason?{reader_reason:readerReason}:{})});
       }
       for(const [event,p] of s.pending){
        const old=before.pending.get(event);
        if(!old || p.attempts!==old.attempts || p.dead!==old.dead)add(token,s,p.dead?'callback_dead':s.gone && !before.gone?'callback_gone':'callback_pending');
       }
      }
     }
     for(const [token,s] of this.previous)if(!current.has(token))add(token,s,s.expires<=this.now()?'subscription_expired':'subscription_removed');
     this.previous=current;this.pauses.observe(transitions);
     if(!this.available)return;
     const entries=[...this.retained(),...added].slice(-HISTORY_LIMIT);
     if(entries.some(e=>!valid(e)))throw Error();
     if(added.length || entries.length!==this.entries.length)this.commit(entries);
    }catch{this.available=false;}
   }
   acknowledged(sub){
    if(!this.available)return;
    try{
     const entry={at:new Date(this.now()).toISOString(),source:sub.source,subscription:digest([sub.id,sub.generation]),kind:'callback_http_acknowledged'};
     if(!valid(entry))throw Error();this.commit([...this.retained(),entry].slice(-HISTORY_LIMIT));
    }catch{this.available=false;}
   }
   status(){return{storage:this.available?'available':'unavailable',retention_ms:HISTORY_TTL,limit:HISTORY_LIMIT,agent_handling:'unknown',coverage:'best_effort',entries:structuredClone(this.retained())};}
   commit(entries){
    writeEntries(this.path,entries,MAX_BYTES);this.entries=entries;
   }
  }
  return {OperationalHistory,validHistoryEntry};
}
