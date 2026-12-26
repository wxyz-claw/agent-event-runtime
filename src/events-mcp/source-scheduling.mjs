import {EventError} from './webhook.mjs';

export const MAX_SUBSCRIPTION_RECORDS=2000;

const DEFERRED=Symbol('events.source.deferred');

// A trusted scheduling signal emitted only by an event source implementation
// when its reader or lane cannot be admitted yet. Identity is carried by a
// private symbol, never by a reason string, code, request input or environment
// flag, so an ordinary failure cannot spoof a scheduling deferral.
export class SourceDeferredError extends EventError {
  constructor(){super(-32015,'source_busy');Object.defineProperty(this,DEFERRED,{value:true});}
}

export function isSourceDeferred(error){
  try{return error?.[DEFERRED]===true;}catch{return false;}
}

// One timer per opted-in, single-scope source. Rebuild it from durable failure
// state on restart. A wake never clears backoff or authorizes a read.
export function watchReadRetries(engine,{blocked,publish}){
  const timers=new Map();
  const signal=AbortSignal.any([engine.sessionController.signal,engine.recoveryController.signal]);
  signal.addEventListener('abort',()=>{
    for(const timer of timers.values())clearTimeout(timer);
    timers.clear();
  },{once:true});
  const active=()=>!signal.aborted && !engine.storageFault && !engine.scansQuiesced && !engine.paused;
  function schedule(source,startup=false){
    if(!source.retryAtDeadline || blocked.has(source.id))return;
    clearTimeout(timers.get(source.id));timers.delete(source.id);
    if(!active())return;
    const now=engine.now();
    const pending=engine.store.state.subscriptions.filter(s=>s.source===source.id && !s.blocked &&
      s.failures>0 && Number.isSafeInteger(s.readRetryAt) && s.expires>Math.max(now,s.readRetryAt));
    const due=Math.min(...pending.map(s=>s.readRetryAt));
    // A deferred or busy read can leave its old deadline in the past. Let the
    // next minute tick handle it instead of creating a tight retry loop.
    if(!pending.length || (!startup && due<=now))return;
    const planned=pending.filter(s=>s.readRetryAt===due).map(({id,generation})=>({id,generation}));
    const matches=s=>s.source===source.id && s.failures>0 && !s.blocked && s.expires>engine.now() &&
      s.readRetryAt===due && planned.some(p=>s.id===p.id && s.generation===p.generation);
    const timer=setTimeout(async()=>{
      if(timers.get(source.id)!==timer)return;
      timers.delete(source.id);
      if(!active() || engine.sourceJobs.has(source.id) || engine.deferScans() ||
         !engine.store.state.subscriptions.some(matches))return;
      if(engine.now()<due){schedule(source);return;}
      try{await engine.runSourceJob(source,undefined,matches);}
      catch{if(active())process.stderr.write('Events retry paused; inspect metadata status\n');}
      finally{if(active())publish();}
    },Math.max(1,due-now));
    timer.unref?.();
    timers.set(source.id,timer);
  }
  engine.onSourceIdle=schedule;
  for(const source of engine.sources.values())schedule(source,true);
}
