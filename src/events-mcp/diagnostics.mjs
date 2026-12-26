import {EventError} from './webhook.mjs';

const STAGES=new Set(['authorization','snapshot','checkpoint']);
const TYPES=new Set(['event_error','type_error','error','unknown']);
const CODES=new Set([-32012,-32014,-32015,-32602]);
// Metadata shared only between a live reader failure and its pause observer.
// Keeping this out of lastFailure's serialized schema preserves rollback.
const readerObservations=new WeakMap();
export function rememberReaderReason(error,reason){readerObservations.set(error,{reader_reason:reason});}
export const readerReasonFor=value=>readerObservations.get(value)?.reader_reason??null;
const deadlineOwners=new Set(['native_reader','cli','exec_file','reader_timer','source_timer','shared_waiter']);
const elapsed=value=>Number.isSafeInteger(value) && value>=0 && value<=86400000;
export function validReaderDeadline(value){
 if(!value || Object.keys(value).sort().join(',')!=='kill_signal_sent,owner,phase,queue_ms,run_ms,shared_wait_ms' ||
    !deadlineOwners.has(value.owner) || typeof value.kill_signal_sent!=='boolean')return false;
 if(value.phase==='shared_wait')return value.queue_ms===null && value.run_ms===null && elapsed(value.shared_wait_ms) && !value.kill_signal_sent;
 return ['queue','execution'].includes(value.phase) && elapsed(value.queue_ms) && elapsed(value.run_ms) && value.shared_wait_ms===null &&
  (value.phase==='execution' || value.run_ms===0 && !value.kill_signal_sent);
}
export function rememberReaderDeadline(error,detail){
 if(validReaderDeadline(detail))readerObservations.set(error,{reader_deadline:detail});
 return error;
}
export const readerDeadlineFor=value=>readerObservations.get(value)?.reader_deadline??null;
export const diagnosticTime=value=>typeof value==='string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(value) && Number.isFinite(Date.parse(value)) && new Date(value).toISOString()===value;
export function scanDiagnostics(subscriptions){
 const failures=subscriptions.map(s=>s.lastFailure).filter(Boolean).sort((a,b)=>b.at.localeCompare(a.at));
 const recoveries=subscriptions.map(s=>s.lastRecoveredAt).filter(Boolean).sort();
 return{failed_scopes:new Set(subscriptions.filter(s=>s.failures>0).map(s=>s.scope)).size,latest_failure:failures[0]??null,latest_recovery_at:recoveries.at(-1)??null};
}
export function scanFreshness(subscriptions,time){
 const measured=subscriptions.filter(s=>s.lastSuccessfulScanAt).sort((a,b)=>a.lastSuccessfulScanAt.localeCompare(b.lastSuccessfulScanAt));
 const age=s=>Math.max(0,Math.floor((time-Date.parse(s.lastSuccessfulScanAt))/1000));
 return{measured_scopes:new Set(measured.map(s=>s.scope)).size,earliest_success_at:measured[0]?.lastSuccessfulScanAt??null,
  newest_success_at:measured.at(-1)?.lastSuccessfulScanAt??null,max_age_seconds:measured.length?age(measured[0]):null,
  min_age_seconds:measured.length?age(measured.at(-1)):null,latest_scan_duration_ms:measured.at(-1)?.lastScanDurationMs??null};
}

// The host declares the only failure labels allowed into diagnostics.
// Unrecognized errors never contribute messages, stack traces or reader output.
export function createDiagnostics({FAILURE_REASONS:REASONS,TRANSIENT_FAILURE_REASONS,FAILURE_DELAYS}){
  function scanFailure(error,stage,time){
   let code=null,reason='unclassified',exception_type='unknown';
   try{
    exception_type=error instanceof EventError?'event_error':error instanceof TypeError?'type_error':error instanceof Error?'error':'unknown';
    if(exception_type==='event_error'){
     try{const value=error.code;if(CODES.has(value))code=value;}catch{}
     try{const value=error.data?.reason;if(REASONS.has(value))reason=value;}catch{}
    }
   }catch{} // A thrown Proxy can itself throw during prototype inspection.
   const failure={at:new Date(time).toISOString(),stage,exception_type,code,reason};
   const observation=readerObservations.get(error);
   if(observation)readerObservations.set(failure,observation);
   return failure;
  }
  function validScanFailure(value){
   return value && typeof value==='object' && !Array.isArray(value) && Object.keys(value).sort().join(',')==='at,code,exception_type,reason,stage' &&
    diagnosticTime(value.at) && STAGES.has(value.stage) && TYPES.has(value.exception_type) &&
    (value.code===null || CODES.has(value.code)) && REASONS.has(value.reason);
  }
  // Stored observability is not a startup contract. Rebuild only the known safe
  // fields; unfamiliar labels never reach status, logs or the rewritten state.
  // Scheduling (failures, readRetryAt, nextPoll) is deliberately untouched.
  function normalizeSavedDiagnostics(sub){
   const value=sub.lastFailure;
   if(value!==undefined){
    const candidate=value && typeof value==='object' && !Array.isArray(value) &&
     Object.keys(value).sort().join(',')==='at,code,exception_type,reason,stage'?
     {at:value.at,stage:value.stage,exception_type:value.exception_type,code:value.code,
      reason:REASONS.has(value.reason)?value.reason:'unclassified'}:null;
    if(validScanFailure(candidate))sub.lastFailure=candidate;
    else delete sub.lastFailure;
   }
   if(sub.lastRecoveredAt!==undefined && (!sub.lastFailure || !diagnosticTime(sub.lastRecoveredAt) || sub.lastRecoveredAt<sub.lastFailure.at))delete sub.lastRecoveredAt;
   if(sub.lastSuccessfulScanAt!==undefined && !diagnosticTime(sub.lastSuccessfulScanAt))delete sub.lastSuccessfulScanAt;
   if(sub.lastScanDurationMs!==undefined && (!sub.lastSuccessfulScanAt || !Number.isSafeInteger(sub.lastScanDurationMs) || sub.lastScanDurationMs<0 || sub.lastScanDurationMs>86400000))delete sub.lastScanDurationMs;
  }
  // Native categories previously arrived as reader_unavailable. Preserve that
  // retry schedule while exposing the reason; diagnostics must not slow recovery.
  function scanRetryDelay(failure,count){
   if(Object.hasOwn(FAILURE_DELAYS,failure.reason))return FAILURE_DELAYS[failure.reason];
   return TRANSIENT_FAILURE_REASONS.has(failure.reason)?Math.min(900000,60000*2**Math.min(count-1,4)):Math.min(3600000,900000*2**Math.min(count,3));
  }
  return {scanFailure,validScanFailure,normalizeSavedDiagnostics,scanRetryDelay};
}
