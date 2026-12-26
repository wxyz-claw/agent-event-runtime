import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {setup,record} from './helpers.mjs';
import {EventError} from '../../src/events-mcp/webhook.mjs';
import {fixtureProfile} from './helpers.mjs';
const {openCoverageGap,reconcileCoverageGap,coverageGapStatus,coverageRecoveryGap,normalizeCoverageGaps}=fixtureProfile.coverage;
const time=Date.UTC(2026,10,13),cp={contract:'fabricated_complete_v1',cursor:'a'};
const source={continuityProofs:['fabricated_interval'],coverageContinuity:()=> 'fabricated_interval'};

test('a declared continuity proof closes only the gap anchored to the unchanged checkpoint',()=>{
 const sub={checkpoint:cp};openCoverageGap(sub,source,{reason:'reader_unavailable',stage:'snapshot'},time);
 reconcileCoverageGap(sub,source,{previousCheckpoint:{...cp,cursor:'other'},checkpoint:cp,snapshot:{}},time+1000);
 assert.equal(sub.coverageGaps[0].end,null);
 reconcileCoverageGap(sub,source,{previousCheckpoint:cp,checkpoint:{...cp,cursor:'b'},snapshot:{}},time+2000);
 assert.equal(sub.coverageGaps[0].end,new Date(time+2000).toISOString());assert.equal(sub.warning,undefined);
 assert.equal(sub.coverageGaps[0].proof,'fabricated_interval');
 const status=coverageGapStatus([sub],source);assert.equal(status.closed,1);assert.equal(status.open,0);
 assert.ok(!JSON.stringify(status).includes(sub.coverageGaps[0].anchor));assert.ok(!JSON.stringify(status).includes('cursor'));
});

test('partial or legacy unknown coverage requires historical reconciliation despite a later proof',()=>{
 for(const sub of [{checkpoint:cp},{checkpoint:cp,warning:'interrupted_scan_review_required'}]){
  openCoverageGap(sub,source,{reason:'observed_coverage_gap',stage:'snapshot'},time,{requiresReconciliation:true});
  reconcileCoverageGap(sub,source,{previousCheckpoint:cp,checkpoint:cp,snapshot:{}},time+1000);
  assert.equal(sub.coverageGaps[0].end,null);assert.equal(coverageGapStatus([sub],source).open,1);
 }
 const sub={checkpoint:cp};openCoverageGap(sub,source,{reason:'reader_unavailable',stage:'snapshot'},time);
 reconcileCoverageGap(sub,{...source,coverageContinuity:()=> 'undeclared_proof'},{previousCheckpoint:cp},time+1);
 assert.equal(sub.coverageGaps[0].end,null);
});
test('a later warning from the compatible previous writer cannot be hidden by earlier gap closure evidence',()=>{
 const sub={checkpoint:cp};openCoverageGap(sub,source,{reason:'reader_unavailable',stage:'snapshot'},time);
 reconcileCoverageGap(sub,source,{previousCheckpoint:cp},time+1000);assert.equal(coverageGapStatus([sub],source).open,0);
 sub.warning='interrupted_scan_review_required';sub.lastFailure={reason:'reader_unavailable',stage:'authorization',at:new Date(time+2000).toISOString()};
 const status=coverageGapStatus([sub],source);assert.equal(status.open,1);assert.equal(status.closed,1);
 assert.equal(status.records.at(-1).start,null);assert.equal(status.records.at(-1).historical_evidence_required,true);
 reconcileCoverageGap(sub,source,{previousCheckpoint:cp},time+3000);assert.equal(coverageGapStatus([sub],source).open,1);
});
test('a legacy warning never invents its historical start from the latest diagnostic failure',()=>{
 const sub={warning:'interrupted_scan_review_required',lastFailure:{at:new Date(time).toISOString(),stage:'authorization',reason:'reader_unavailable'}};
 const status=coverageGapStatus([sub],source);assert.equal(status.open,1);assert.equal(status.records[0].start,null);
 assert.equal(sub.lastFailure.at,new Date(time).toISOString(),'the known latest failure remains available separately');
});
test('restart normalizes an earlier saved legacy interval while retaining the known latest failure',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();
 const sub=h.store.state.subscriptions[0],at=new Date(h.now()).toISOString();
 sub.warning='interrupted_scan_review_required';sub.lastFailure={at,stage:'authorization',exception_type:'event_error',code:-32015,reason:'reader_unavailable'};
 sub.coverageGaps=[{reason:'legacy_coverage_uncertain',stage:'authorization',start:at,end:null,anchor:null,requiresReconciliation:true,proof:null}];h.store.save();h.restart();
 assert.equal(h.store.state.subscriptions[0].coverageGaps[0].start,null);
 assert.equal(h.engine.status().sources[0].coverage_gaps.records[0].start,null);
 assert.equal(h.store.state.subscriptions[0].lastFailure.at,at);
});

test('engine persists a reason/start gap, retains it after process recovery, and closes only with source evidence',async t=>{
 const h=setup(t);h.rows([record('old','v0')]);await h.engine.subscribe(h.params());await h.engine.tick();
 const snapshot=h.source.snapshot;h.source.snapshot=async()=>{throw new EventError(-32015,'reader_unavailable');};
 h.advance(60000);await h.engine.tick();const start=new Date(h.now()).toISOString();
 assert.equal(h.store.state.subscriptions[0].coverageGaps[0].start,start);
 h.restart();h.source.snapshot=snapshot;h.advance(60000);await h.engine.tick();
 assert.equal(h.engine.status().sources[0].coverage_gaps.open,1,'process recovery cannot erase missing history');
 h.source.continuityProofs=['fabricated_interval'];h.source.coverageContinuity=()=> 'fabricated_interval';
 h.advance(60000);await h.engine.tick();
 assert.equal(h.engine.status().sources[0].coverage_gaps.open,0);assert.equal(h.engine.status().sources[0].coverage_gaps.closed,1);
 h.restart();assert.equal(h.engine.status().sources[0].coverage_gaps.closed,1);
});

test('malformed optional saved gap metadata cannot block startup or expose arbitrary strings',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();
 const path=join(h.directory,'state.json'),saved=JSON.parse(readFileSync(path,'utf8'));
 saved.subscriptions[0].coverageGaps=[{reason:'PRIVATE_GAP_SENTINEL',body:'PRIVATE_GAP_SENTINEL'}];
 saved.subscriptions[0].coverageGapHistoryPruned='PRIVATE_GAP_SENTINEL';
 writeFileSync(path,JSON.stringify(saved));h.restart();
 assert.equal(h.engine.status().sources[0].coverage_gaps.open,1);
 assert.ok(!JSON.stringify(h.engine.status()).includes('PRIVATE_GAP_SENTINEL'));
 assert.ok(!readFileSync(path,'utf8').includes('PRIVATE_GAP_SENTINEL'));
});

const rolling={...source,canRecheckInterruption:reason=>reason==='reader_unavailable'};
const outage={reason:'reader_unavailable',stage:'authorization'};
test('later verified recoveries prune only closed intervals and preserve a legacy unknown start',()=>{
 const sub={checkpoint:cp,warning:'interrupted_scan_review_required'};
 for(let i=0;i<18;i++){
  const at=time+i*10000;
  openCoverageGap(sub,rolling,outage,at);
  openCoverageGap(sub,rolling,outage,at+1000);
  assert.equal(coverageRecoveryGap(sub,rolling).start,new Date(at).toISOString());
  const next={...cp,cursor:String(i)};
  reconcileCoverageGap(sub,rolling,{previousCheckpoint:sub.checkpoint,checkpoint:next,snapshot:{}},at+2000);
  sub.checkpoint=next;
  normalizeCoverageGaps(sub,rolling);
 }
 const status=coverageGapStatus([sub],rolling);
 assert.equal(status.closed,15);
 assert.equal(status.open,1);
 assert.equal(status.history_pruned,3);
 assert.equal(status.records[0].start,null);
 assert.equal(status.records[0].historical_evidence_required,true);
 assert.equal(status.records[1].start,new Date(time+30000).toISOString());
 assert.equal(sub.warning,'interrupted_scan_review_required');
});

test('an unrelated source, malformed hint or changed checkpoint cannot claim a later recovery',()=>{
 for(const change of ['other source','malformed','checkpoint','new warning','ineligible failure']){
  const sub={checkpoint:cp,warning:'interrupted_scan_review_required'};
  const current=change==='other source'?source:rolling;
  openCoverageGap(sub,current,outage,time);
  if(change==='malformed')sub.coverageInterruption={...sub.coverageInterruption,reason:'PRIVATE_SENTINEL'};
  if(change==='checkpoint')sub.checkpoint={...cp,cursor:'different'};
  if(change==='new warning')openCoverageGap(sub,current,{stage:'snapshot',reason:'observed_coverage_gap'},time+1,{requiresReconciliation:true});
  if(change==='ineligible failure')openCoverageGap(sub,current,{stage:'snapshot',reason:'reader_contract_invalid'},time+1);
  normalizeCoverageGaps(sub,current);
  assert.equal(coverageRecoveryGap(sub,current),undefined,change);
  assert.equal(sub.coverageInterruption,undefined,change);
  reconcileCoverageGap(sub,current,{previousCheckpoint:sub.checkpoint,checkpoint:cp,snapshot:{}},time+2000);
  assert.equal(coverageGapStatus([sub],current).closed,0,change);
  assert.equal(coverageGapStatus([sub],current).open,1,change);
 }
});
