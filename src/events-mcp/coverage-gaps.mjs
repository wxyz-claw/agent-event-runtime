import {digest} from './hash.mjs';
import {diagnosticTime} from './diagnostics.mjs';

export function createCoverage({FAILURE_REASONS}){
  const KEYS='anchor,end,proof,reason,requiresReconciliation,stage,start';
  // A latest failure is not evidence of when an older warning first began.
  // Keep that timestamp in diagnostics and leave the historical start unknown.
  const legacy=sub=>({reason:'legacy_coverage_uncertain',stage:['authorization','snapshot','checkpoint'].includes(sub.lastFailure?.stage)?sub.lastFailure.stage:'snapshot',start:null,end:null,anchor:null,requiresReconciliation:true,proof:null});
  const reason=value=>FAILURE_REASONS.has(value)||['legacy_coverage_uncertain','observed_coverage_gap'].includes(value);
  const validGap=(row,source)=>row&&Object.keys(row).sort().join(',')===KEYS&&reason(row.reason)&&['authorization','snapshot','checkpoint'].includes(row.stage)&&
    (row.start===null||diagnosticTime(row.start))&&(row.end===null||diagnosticTime(row.end)&&row.start!==null&&row.end>=row.start)&&
    (row.anchor===null||typeof row.anchor==='string'&&/^[a-f0-9]{64}$/.test(row.anchor))&&typeof row.requiresReconciliation==='boolean'&&
    (row.end===null?row.proof===null:typeof row.proof==='string'&&source?.continuityProofs?.includes(row.proof));
  function rows(sub,source){
   if(sub.coverageGaps===undefined)return sub.warning?[legacy(sub)]:[];
   if(!Array.isArray(sub.coverageGaps)||sub.coverageGaps.length>16||sub.coverageGaps.some(row=>!validGap(row,source))||sub.coverageGaps.filter(row=>row.end===null).length>1)return[legacy(sub)];
   const entries=structuredClone(sub.coverageGaps);
   // The initial replacement may already have materialized a legacy warning
   // using its latest diagnostic time. That is still not a historical start.
   for(const row of entries)if(row.reason==='legacy_coverage_uncertain'&&row.end===null&&row.anchor===null)row.start=null;
   // An older compatible writer can record a new warning without knowing about
   // these intervals. Earlier closure evidence must never hide that later gap.
   if(sub.warning&&!entries.some(row=>row.end===null))return[...entries.slice(-15),legacy(sub)];
   return entries;
  }
  function normalizeCoverageGaps(sub,source){
   // Legacy warnings remain byte-for-byte compatible until another scan writes
   // evidence. Malformed optional metadata becomes an unresolved safe gap.
   if(sub.coverageGaps!==undefined){sub.coverageGaps=rows(sub,source);if(sub.coverageGaps.some(row=>row.end===null))sub.warning='interrupted_scan_review_required';}
   if(sub.coverageInterruption!==undefined){
    try{
     if(!interruption(sub,source,rows(sub,source),sub.checkpoint))delete sub.coverageInterruption;
    }catch{delete sub.coverageInterruption;}
   }
   if(sub.coverageGapHistoryPruned!==undefined&&(!Number.isSafeInteger(sub.coverageGapHistoryPruned)||sub.coverageGapHistoryPruned<0||sub.coverageGapHistoryPruned>1000000))delete sub.coverageGapHistoryPruned;
  }
  function appendGap(sub,entries,row){
   // Keep the historical row even when it precedes all the closed intervals.
   if(entries.length===16){
    const oldestClosed=entries.findIndex(entry=>entry.end!==null);
    if(oldestClosed<0)return;
    entries.splice(oldestClosed,1);
    sub.coverageGapHistoryPruned=Math.min(1000000,(sub.coverageGapHistoryPruned??0)+1);
   }
   entries.push(row);
   sub.coverageGaps=entries;
  }
  function anchoredGap(entries,checkpoint){
   const open=entries.find(row=>row.end===null);
   if(open && open.start!==null && !open.requiresReconciliation && open.anchor===digest(checkpoint??null))return open;
  }
  // Older readers accept only one open row. A later interruption is a candidate
  // for a proof inside that interval, never a replacement for its missing history.
  function interruption(sub,source,entries,checkpoint){
   const candidate=sub.coverageInterruption;
   if(!candidate || !validGap(candidate,source) || candidate.end!==null ||
      !source?.canRecheckInterruption?.(candidate.reason))return;
   const older=entries.find(row=>row.end===null);
   if(older && (older.start===null || older.start<=candidate.start))return anchoredGap([candidate],checkpoint);
  }
  function openCoverageGap(sub,source,diagnostic,at,{requiresReconciliation=false}={}){
   try{
    const entries=rows(sub,source),open=entries.find(row=>row.end===null);
    const pending=interruption(sub,source,entries,sub.checkpoint);
    delete sub.coverageInterruption;
    const newGap=()=>({
     reason:reason(diagnostic.reason)?diagnostic.reason:'unclassified',stage:diagnostic.stage,
     start:new Date(at).toISOString(),end:null,anchor:digest(sub.checkpoint??null),requiresReconciliation,proof:null
    });
    if(!open)appendGap(sub,entries,newGap());
    else{
     open.requiresReconciliation||=requiresReconciliation;
     sub.coverageGaps=entries;
     if(!requiresReconciliation && source?.canRecheckInterruption?.(diagnostic.reason) &&
        (!anchoredGap(entries,sub.checkpoint) || !source.canRecheckInterruption(open.reason))){
      sub.coverageInterruption=pending??newGap();
     }
    }
   }catch{} // Optional observability never aborts source work.
   sub.warning='interrupted_scan_review_required';
  }
  function recoveryTarget(sub,source,entries,checkpoint){
   return interruption(sub,source,entries,checkpoint)??anchoredGap(entries,checkpoint);
  }
  function coverageRecoveryGap(sub,source){
   try{
    if(typeof source.coverageContinuity==='function')return recoveryTarget(sub,source,rows(sub,source),sub.checkpoint);
   }catch{} // Recovery hints are optional; a failed read cannot prove coverage.
  }
  function reconcileCoverageGap(sub,source,{previousCheckpoint,checkpoint,snapshot},at){
   try{
    const entries=rows(sub,source),open=recoveryTarget(sub,source,entries,previousCheckpoint);
    // An unproved attempt cannot be carried forward across a committed scan.
    delete sub.coverageInterruption;
    if(!open||typeof source.coverageContinuity!=='function')return;
    const proof=source.coverageContinuity({previousCheckpoint,checkpoint,snapshot,subscriptionId:sub.id,gap:structuredClone(open)});
    if(typeof proof!=='string'||!source.continuityProofs?.includes(proof))return;
    const end=new Date(at).toISOString();if(open.start===null||end<open.start)return;
    open.end=end;open.proof=proof;
    if(entries.includes(open)){
     sub.coverageGaps=entries;
     delete sub.warning;
    }else{
     appendGap(sub,entries,open);
     sub.warning='interrupted_scan_review_required';
    }
   }catch{} // Lack of a proof retains the gap; one good scan is not a proof.
  }
  function hasCoverageGap(sub,source){return rows(sub,source).some(row=>row.end===null);}
  function coverageGapStatus(subscriptions,source){
   const entries=subscriptions.flatMap(sub=>rows(sub,source));
   return{open:entries.filter(row=>row.end===null).length,closed:entries.filter(row=>row.end!==null).length,
    history_pruned:subscriptions.reduce((sum,sub)=>sum+(Number.isSafeInteger(sub.coverageGapHistoryPruned)?Math.max(0,Math.min(1000000,sub.coverageGapHistoryPruned)):0),0),
    records:entries.slice(-16).map(({reason,stage,start,end,proof,requiresReconciliation})=>({reason,stage,start,end,evidence:proof,historical_evidence_required:requiresReconciliation}))};
  }
  return {normalizeCoverageGaps,openCoverageGap,coverageRecoveryGap,reconcileCoverageGap,hasCoverageGap,coverageGapStatus};
}
