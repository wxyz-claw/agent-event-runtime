import {MAX_STATE_BYTES} from './store.mjs';
import {createProfile} from './profile.mjs';
import {createCatalog} from './catalog.mjs';
import {randomUUID} from 'node:crypto';
import {digest} from './hash.mjs';
import {EventError,callbackURL,signingKey,verifyCallback,signedHeaders,webhookPost} from './webhook.mjs';
import {scanDiagnostics,scanFreshness} from './diagnostics.mjs';
import {isSourceDeferred,SourceDeferredError,MAX_SUBSCRIPTION_RECORDS} from './source-scheduling.mjs';
import {deliveryRetryDelay} from './retry-delay.mjs';
import {retryTarget} from './source-retry.mjs';

const id=value=>typeof value==='string' && /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/.test(value);
const LIMITS={subscriptions:50,records:20000,pending:1000,deliveries:20};
const CHANGES=['created','modified'],VARIANTS=[...CHANGES,'changed'];
const variants=source=>source.changeKind?[source.changeKind,'changed']:VARIANTS;
const name=(source,change)=>`${source.id}.${source.recordType}.${change}`;
const accepts=(source,event,change)=>CHANGES.includes(change) && (!source.changeKind || source.changeKind===change) && [name(source,change),name(source,'changed')].includes(event);
const group=(source,scope)=>digest([source,scope]);
const catalogOwner=Symbol('catalogOwner');
// Never put authorization evidence on the wire. A composite dispatcher can
// recheck the exact grants after its last backend settles without new reads.
const catalogChecks=new WeakMap();
export function currentCatalog(value){
  const check=catalogChecks.get(value);
  if(!check)return value;
  // A trusted host can remove definitions and filter a scope enum in place.
  // Use the fresh engine view only as an upper bound on that narrower view.
  const current=check(),available=new Map(current.events.map(event=>[event.name,event]));
  const events=[],sources=new Set();
  for(const event of value.events){
    sources.add(event.name.split('.')[0]);
    const fresh=available.get(event.name);
    if(!fresh)continue;
    const field=fresh.inputSchema.required[0],allowed=fresh.inputSchema.properties[field].enum;
    const schema=event.inputSchema,properties=schema?.properties,filter=properties?.[field];
    if(!Array.isArray(filter?.enum))continue;
    const scopes=filter.enum.filter(scope=>allowed.includes(scope));
    if(!scopes.length)continue;
    events.push(scopes.length===filter.enum.length?event:{...event,inputSchema:{...schema,
      properties:{...properties,[field]:{...filter,enum:scopes}}}});
  }
  // Do not reintroduce diagnostics for a source the host filtered out.
  const gaps=new Set(value._meta?.source_catalog_gaps??[]);
  for(const gap of current._meta?.source_catalog_gaps??[]){
    if(sources.has(gap.split(':')[1]))gaps.add(gap);
  }
  return{...value,events,...(gaps.size?{_meta:{...value._meta,source_catalog_gaps:[...gaps]}}:{})};
}
const keys=(value,expected)=>value && typeof value==='object' && !Array.isArray(value) && Object.keys(value).sort().join(',')===[...expected].sort().join(',');
const iso=value=>typeof value==='string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(value) && Number.isFinite(Date.parse(value));
const dataKeys=s=>['source',s.scopeKey,'record_id','version','change_type','observed_at',...(s.contextKeys??[])];
export const stateBinding=(owner,maxTtlMs,sessionMs,sources)=>digest([owner,maxTtlMs,sessionMs,sources.map(s=>[s.id,s.recordType,s.scopeKey,[...s.scopes].sort(),s.contract,...(s.firstObservation?[s.firstObservation]:[]),...(s.changeKind?[s.changeKind]:[])]).sort()]);
// A trusted source opts in with a synchronous principal digest. Never treat
// an async result as proof or let a rejected optional proof escape the job.
function bindingOf(read){
  try{
    const value=read();
    if(typeof value==='string' && /^[a-f0-9]{64}$/.test(value))return value;
    if(value && typeof value.then==='function')Promise.resolve(value).catch(()=>{});
  }catch{}
}
// Give each budget-sized block the first turn, then alternate its two
// halves. When other jobs spend part of the budget, a fixed stride could
// otherwise keep the very same tail behind the cutoff on every sweep.
function pressureStart(size,limit,round){
  const width=Math.min(limit,size),blocks=Math.ceil(size/width);
  const offset=Math.floor(round/blocks)%width;
  return ((round%blocks)*width + Math.floor(offset/2) + (offset%2)*Math.ceil(width/2))%size;
}
// This order only breaks ties in the normal ready/deadline sort. A persisted
// failure can schedule a turn, never authorize an attempt. Rotate just the
// active competitors so sparse scope lists cannot swallow a whole round.
function pressureOrder(source,subscriptions,now){
  const waiting=subscriptions.filter(s=>s.source===source.id && !s.blocked && s.expires>now &&
    s.failures>0 && s.readRetryAt<=now && s.lastFailure?.stage==='checkpoint' &&
    s.lastFailure.reason==='state_budget_exhausted' && s.pending.some(p=>!p.dead && p.nextAttempt<=now));
  const peers=new Set(waiting.map(s=>s.scope));
  if(peers.size<2)return source.scopes;
  const ring=source.scopes.filter(scope=>peers.has(scope));
  const round=Math.max(...waiting.map(s=>s.failures));
  let turn=pressureStart(ring.length,LIMITS.deliveries,round);
  return source.scopes.map(scope=>peers.has(scope)?ring[turn++%ring.length]:scope);
}
function observationCounts(source,subscriptions){
 if(!source.observationCounts)return{};
 const result={};
 for(const sub of subscriptions)for(const [key,value] of Object.entries(source.observationCounts(sub.checkpoint,sub.observationHistory)??{})){
  if(!/^[a-z][a-z_]{0,40}$/.test(key) || !Number.isSafeInteger(value) || value<0 || value>(key.endsWith('_bytes')?MAX_STATE_BYTES:1000000))throw new Error('invalid_observation_counts');
  result[key]=source.summedObservationCounts?.includes(key)?(result[key]??0)+value:Math.max(result[key]??0,value);
 }
 return{observation_counts:result};
}
async function bounded(operation,milliseconds,parentSignal,shortened=false){
  const controller=new AbortController(),signal=parentSignal?AbortSignal.any([parentSignal,controller.signal]):controller.signal;
  let timer,abort;
  try{
    const cancelled=new Promise((_,reject)=>{
      abort=()=>reject(signal.reason instanceof EventError?signal.reason:new EventError(-32015,'source_cancelled'));
      signal.addEventListener('abort',abort,{once:true});
      if(signal.aborted)abort();
    });
    if(signal.aborted)return await cancelled;
    timer=setTimeout(()=>controller.abort(shortened?new SourceDeferredError():new EventError(-32015,'source_deadline_exceeded')),milliseconds);
    return await Promise.race([operation(signal),cancelled]);
  }finally{clearTimeout(timer);signal.removeEventListener('abort',abort);controller.abort();}
}

// Sources own authorization and scan evidence. The engine sees only stable
// identifiers/versions, opaque checkpoints and explicit complete observations.
export class EventEngine {
  // Only the live authorization decision can attest an opaque checkpoint.
  // A new decision fences an older drain even when its access epoch is unchanged.
  #pendingGrants=new Map();
  #boundSources=new Set();
  constructor({store,owner,sources,profile,retiredSources=[],post=webhookPost,now=Date.now,maxTtlMs=600000,sessionMs=1800000,sourceTimeoutMs=180000,authorizeTimeoutMs=60000,enrollmentQuietMs=0,retainDelivery,readerDiagnostics,dispositionStatus}) {
    if(!id(owner) || !Array.isArray(sources) || !sources.length || sources.length>10)throw new Error('explicit_owner_and_sources_required');
    this.store=store;this.owner=owner;this.sources=new Map();this.post=post;this.now=now;this.maxTtlMs=maxTtlMs;
    if(retainDelivery!==undefined && typeof retainDelivery!=='function')throw new Error('invalid_delivery_retainer');
    this.retainDelivery=retainDelivery;
    if(readerDiagnostics!==undefined && typeof readerDiagnostics!=='function')throw Error('invalid_reader_diagnostics');
    this.readerDiagnostics=readerDiagnostics;
    if(dispositionStatus!==undefined && typeof dispositionStatus!=='function')throw Error('invalid_disposition_status');
    this.dispositionStatus=dispositionStatus;
    if(!Number.isSafeInteger(sourceTimeoutMs) || sourceTimeoutMs<=0 || sourceTimeoutMs>180000 || !Number.isSafeInteger(authorizeTimeoutMs) || authorizeTimeoutMs<=0 || authorizeTimeoutMs>60000)throw new Error('invalid_source_deadline');
    this.sourceTimeoutMs=sourceTimeoutMs;this.authorizeTimeoutMs=authorizeTimeoutMs;
    if(!Number.isSafeInteger(enrollmentQuietMs) || enrollmentQuietMs<0 || enrollmentQuietMs>10000)throw new Error('invalid_enrollment_quiet_interval');
    this.enrollmentQuietMs=enrollmentQuietMs;this.enrollmentSettlesAt=0;
    for(const source of sources){
      if(!/^[a-z][a-z0-9-]{0,31}$/.test(source.id) || !/^[a-z][a-z0-9_]{0,31}$/.test(source.recordType) ||
         !/^[a-z][a-z0-9_]{0,31}$/.test(source.scopeKey) || ['source','record_id','version','change_type','observed_at'].includes(source.scopeKey) ||
         !/^[a-z][a-z0-9_]{0,79}$/.test(source.contract) || !Array.isArray(source.scopes) || !source.scopes.length ||
         source.scopes.length>50 || source.scopes.some(scope=>!id(scope)) || new Set(source.scopes).size!==source.scopes.length ||
         typeof source.authorize!=='function' || typeof source.snapshot!=='function' ||
         source.independentSubscriptions!==undefined && source.independentSubscriptions!==true ||
         source.changeKind!==undefined && !CHANGES.includes(source.changeKind) ||
         source.firstObservation!==undefined && source.firstObservation!=='emit' ||
         source.retryAtDeadline!==undefined && (source.retryAtDeadline!==true || source.scopes.length!==1) ||
         source.beginAuthorizationRecovery!==undefined && typeof source.beginAuthorizationRecovery!=='function' ||
         source.pendingBinding!==undefined && typeof source.pendingBinding!=='function' ||
         source.checkpointCommitted!==undefined && typeof source.checkpointCommitted!=='function' ||
         !Number.isSafeInteger(source.pollMs) || source.pollMs<60000 || this.sources.has(source.id))throw new Error('invalid_source_contract');
      if(source.contextKeys!==undefined && (!Array.isArray(source.contextKeys) || source.contextKeys.length>2 || new Set(source.contextKeys).size!==source.contextKeys.length || source.contextKeys.some(key=>!/^[a-z][a-z0-9_]{0,31}$/.test(key) || dataKeys({...source,contextKeys:[]}).includes(key))))throw new Error('invalid_source_context');
      this.sources.set(source.id,source);
      if(source.pendingBinding)this.#boundSources.add(source.id);
    }
    this.profile=profile??createProfile(createCatalog(sources.map(({id,recordType,failures,continuityProofs})=>({id,recordType,failures,continuityProofs}))));
    this.retiredSources=new Map();
    if(!Array.isArray(retiredSources) || retiredSources.length>10)throw new Error('invalid_retired_sources');
    for(const source of retiredSources){
      if(!keys(source,['id','recordType','scopeKey','scopes']) || !/^[a-z][a-z0-9-]{0,31}$/.test(source.id) || !/^[a-z][a-z0-9_]{0,31}$/.test(source.recordType) || !/^[a-z][a-z0-9_]{0,31}$/.test(source.scopeKey) || !Array.isArray(source.scopes) || !source.scopes.length || source.scopes.length>50 || source.scopes.some(scope=>!id(scope)) || new Set(source.scopes).size!==source.scopes.length || this.sources.has(source.id) || this.retiredSources.has(source.id))throw new Error('invalid_retired_sources');
      this.retiredSources.set(source.id,source);
    }
    const binding=stateBinding(owner,maxTtlMs,sessionMs,sources);
    const state=store.state;
    if(state.binding && state.binding!==binding)throw new Error('state_binding_mismatch');
    if(!state.binding && (state.subscriptions.length || !keys(state,['schema','subscriptions'])))throw new Error('legacy_state_requires_review');
    if(state.binding && !keys(state,['schema','subscriptions','binding','access','session']))throw new Error('invalid_saved_state');
    const startedAt=now();
    state.binding=binding;state.access??={};state.session??={startedAt,expiresAt:sessionMs===null?null:startedAt+sessionMs,ended:false};
    if((sessionMs!==null && (!Number.isSafeInteger(sessionMs) || sessionMs<=0 || sessionMs>86400000)) || !Number.isSafeInteger(maxTtlMs) || maxTtlMs<=0 || maxTtlMs>86400000 ||
       !Number.isSafeInteger(state.session.startedAt) || (sessionMs===null?state.session.expiresAt!==null:!Number.isSafeInteger(state.session.expiresAt) || state.session.expiresAt-state.session.startedAt!==sessionMs) || state.session.startedAt>now() ||
       typeof state.session.ended!=='boolean')throw new Error('invalid_session');
    this.queue=Promise.resolve();this.tickets=new Map();this.sourceJobs=new Map();this.deliveryBudget={remaining:LIMITS.deliveries};this.deliveryBudgetResetAt=0;this.storageFault=false;this.pendingCreates=0;this.pendingEnrollments=0;this.paused=false;this.sessionController=new AbortController();this.scanLeases=new Set();this.scansQuiesced=false;
    this.recoveryController=new AbortController();
    this.validateState();this.history=new this.profile.history.OperationalHistory(store,{now});this.prune();this.persist();if(state.session.expiresAt!==null && now()>=state.session.expiresAt)this.endSession();
  }
  validateState(){
    if(!this.store.state.access || typeof this.store.state.access!=='object' || Array.isArray(this.store.state.access) ||
       this.store.state.subscriptions.length>LIMITS.subscriptions)throw new Error('invalid_saved_state');
    for(const [key,a] of Object.entries(this.store.state.access))if(!/^[a-f0-9]{64}$/.test(key) || !keys(a,['epoch','status']) || !Number.isSafeInteger(a.epoch) || a.epoch<0 || !['authorized','unavailable','denied'].includes(a.status))throw new Error('invalid_saved_access');
    for(const sub of this.store.state.subscriptions){
      const s=this.sources.get(sub.source);
      if(!s || sub.owner!==this.owner || !s.scopes.includes(sub.scope) || !variants(s).some(variant=>name(s,variant)===sub.name) ||
         !id(sub.generation) || !Number.isSafeInteger(sub.expires) || this.store.state.session.expiresAt!==null && sub.expires>this.store.state.session.expiresAt || typeof sub.records!=='object' || !sub.records || Array.isArray(sub.records) ||
         !Array.isArray(sub.pending) || !Number.isSafeInteger(sub.sequence) || sub.sequence<0 || !Number.isSafeInteger(sub.configRevision) || sub.configRevision<1 ||
         typeof sub.baselinePending!=='boolean' || !Number.isSafeInteger(sub.failures) || sub.failures<0 || !Number.isFinite(sub.nextPoll))throw new Error('invalid_saved_state');
      this.profile.diagnostics.normalizeSavedDiagnostics(sub);
      this.profile.coverage.normalizeCoverageGaps(sub,s);
      callbackURL(sub.url);signingKey(sub.secret);
      if(sub.id!==this.key({name:sub.name,arguments:{[s.scopeKey]:sub.scope},delivery:{mode:'webhook',url:sub.url}}).id)throw new Error('invalid_saved_identity');
      this.validateRecords(Object.entries(sub.records).map(([id,version])=>({id,version})));
      if(!sub.baselinePending && (!sub.checkpoint || sub.checkpoint.contract!==s.contract || Buffer.byteLength(JSON.stringify(sub.checkpoint))>65536))throw new Error('invalid_saved_checkpoint');
      if(!sub.baselinePending && s.validateCheckpoint)try{s.validateCheckpoint(sub.checkpoint,sub.records);}catch{throw new Error('invalid_saved_checkpoint');}
      if(sub.observationHistory!==undefined){
        if(!s.validateObservationHistory)throw Error('unexpected_observation_history');
        s.validateObservationHistory(sub.observationHistory);
      }
      if(sub.previousSecret)signingKey(sub.previousSecret);
      const seen=new Set();
      for(const p of sub.pending){
        if(!keys(p?.event,['eventId','name','timestamp','data','cursor']) || !keys(p.event.data,[...dataKeys(s),...(s.lateObservation && p.event.data?.late===true?['late']:[])]) || (s.contextKeys??[]).some(key=>!id(p.event.data[key])) ||
           p.event.name!==sub.name || p.event.cursor!==null || !iso(p.event.timestamp) || p.event.timestamp!==p.event.data.observed_at ||
           !accepts(s,sub.name,p.event.data.change_type) || p.event.data.source!==s.id || p.event.data[s.scopeKey]!==sub.scope ||
           !id(p.event.eventId) || !Number.isSafeInteger(p.attempts) || p.attempts<0 || !Number.isFinite(p.nextAttempt) ||
           !id(p.event.data.record_id) || !/^[a-f0-9]{64}$/.test(p.event.data.version) || seen.has(p.event.eventId))throw new Error('invalid_saved_outbox');
        seen.add(p.event.eventId);
      }
    }
    this.budget();
  }
  validateRecords(records){
    if(!Array.isArray(records) || records.length>MAX_SUBSCRIPTION_RECORDS)throw new EventError(-32015,'source_budget_exhausted');
    const seen=new Set();
    for(const r of records){
      if(!r || !id(r.id) || seen.has(r.id) || (r.version!==null && !/^[a-f0-9]{64}$/.test(r.version)))throw new EventError(-32015,'invalid_source_observation');
      seen.add(r.id);
    }
  }
  budget(pendingLimit){
    const subs=this.store.state.subscriptions;
    if(subs.some(s=>Object.keys(s.records).length>MAX_SUBSCRIPTION_RECORDS) || subs.reduce((n,s)=>n+Object.keys(s.records).length,0)>LIMITS.records)
      throw new EventError(-32015,'state_budget_exhausted');
    if(subs.reduce((n,s)=>n+s.pending.length,0)>LIMITS.pending)
      throw pendingLimit?.()??new EventError(-32015,'state_budget_exhausted');
  }
  persist(){this.#commit(()=>this.store.save());}
  failStorage(){
    this.storageFault=true;
    this.sessionController.abort(new EventError(-32015,'storage_uncertain_restart_required'));
    throw new EventError(-32015,'storage_uncertain_restart_required');
  }
  #commit(writeOrCheck){
    try{writeOrCheck();this.refreshScanLeases();}catch{this.failStorage();}
    this.history?.observe(this.store.state);
  }
  // A snapshot lease follows the exact planned generations and their finite
  // authorization lifetime, independently of the scheduler's next tick.
  refreshScanLeases(){
    for(const lease of this.scanLeases){
      clearTimeout(lease.timer);
      const live=this.store.state.subscriptions.filter(s=>lease.identities.some(i=>i.id===s.id && i.generation===s.generation) && !s.blocked && s.expires>this.now());
      if(this.scansQuiesced || !live.length || !this.granted(lease.key,lease.epoch))lease.controller.abort(new EventError(-32015,'source_cancelled'));
      else lease.timer=setTimeout(()=>this.refreshScanLeases(),Math.max(1,Math.max(...live.map(s=>s.expires))-this.now()));
      lease.timer?.unref();
    }
  }
  async leasedSnapshot(source,scope,plan,key,epoch){
    const lease={controller:new AbortController(),identities:plan.subscriptions,key,epoch};this.scanLeases.add(lease);this.refreshScanLeases();
    try{return await bounded(signal=>{
      const options={subscriptions:plan.subscriptions,signal,authorizationEpoch:epoch,now:this.now};
      if(source.independentSubscriptions)options.allowPartial=true;
      if(source.independentSubscriptions && plan.subscriptions.length>1){
        // Keep a margin for projecting results and returning the partial scan.
        // A slow peer gets at most two thirds of a shared lease. The remainder
        // stays available to other readers. Never extend the outer deadline.
        const budget=this.sourceTimeoutMs,cutoff=performance.now()+budget*0.9;
        options.readWithinBudget=operation=>{
          const remaining=cutoff-performance.now();
          if(remaining<budget*0.1)throw new SourceDeferredError();
          const share=budget*2/3;
          return bounded(operation,Math.max(1,Math.floor(Math.min(share,remaining))),signal,remaining<share);
        };
      }
      return source.snapshot(scope,options);
    },this.sourceTimeoutMs,AbortSignal.any([this.sessionController.signal,lease.controller.signal]));}
    finally{clearTimeout(lease.timer);this.scanLeases.delete(lease);lease.controller.abort();}
  }
  quiesceScans(){
    this.scansQuiesced=true;
    this.recoveryController.abort(new EventError(-32015,'source_cancelled'));
    this.refreshScanLeases();
  }
  checkSession(){
    if(this.store.state.session.expiresAt!==null && this.now()>=this.store.state.session.expiresAt && !this.store.state.session.ended)this.endSession();
    if(this.store.state.session.ended)throw new EventError(-32014,'session_ended');
    if(this.paused)throw new EventError(-32014,'service_paused');
    if(this.storageFault)throw new EventError(-32015,'storage_uncertain_restart_required');
  }
  endSession(){
    this.sessionController.abort(new EventError(-32015,'source_cancelled'));
    if(this.storageFault)throw new EventError(-32015,'storage_uncertain_restart_required');
    if(this.store.state.session.ended)return;
    this.store.state.session.ended=true;this.store.state.subscriptions=[];this.store.state.access={};
    for(const t of this.tickets.values())t.version++;
    this.persist();
  }
  pause(){this.paused=true;this.sessionController.abort(new EventError(-32015,'source_cancelled'));}
  exclusive(operation){return this.#exclusive(operation);}
  #enqueue(operation){
    const work=this.queue.then(operation);
    this.queue=work.catch(()=>{});return work;
  }
  #exclusive(operation, idlePlan){
    return this.#enqueue(async()=>{
      this.checkSession();
      // Only an ordinary tick's empty scope has no operation to roll back.
      // Check membership inside this queue, after any queued enrollment.
      if(idlePlan && !this.scansQuiesced && !this.store.state.subscriptions.some(s=>s.source===idlePlan.source && s.scope===idlePlan.scope))
        return await (this.deferScans()?{enrollmentPending:true}:null);
      const before=structuredClone(this.store.state);
      try{return await operation();}catch(error){if(!this.storageFault)this.store.state=before;throw error;}
    });
  }
  prune(){
    const before=this.store.state.subscriptions.length;
    this.store.state.subscriptions=this.store.state.subscriptions.filter(s=>s.expires>this.now() || this.scansQuiesced && s.pending.length>0);
    let changed=this.store.state.subscriptions.length!==before;
    for(const s of this.store.state.subscriptions)if(s.rotateUntil<=this.now()){delete s.previousSecret;delete s.rotateUntil;changed=true;}
    return changed;
  }
  key(params,{retired=false}={}){
    const source=[...this.sources.values(),...(retired?this.retiredSources.values():[])].find(s=>variants(s).some(variant=>name(s,variant)===params?.name));
    if(!source)throw new EventError(-32602,'invalid_event');
    const args=params.arguments;
    if(!args || Object.keys(args).length!==1 || !id(args[source.scopeKey]))throw new EventError(-32602,'invalid_arguments');
    const scope=args[source.scopeKey];if(!source.scopes.includes(scope))throw new EventError(-32012,'scope_forbidden');
    if(params.delivery?.mode!=='webhook')throw new EventError(-32602,'unsupported_delivery');
    const url=callbackURL(params.delivery.url).href;
    return{id:'sub_'+digest([this.owner,url,params.name,{[source.scopeKey]:scope}]),owner:this.owner,source:source.id,scope,name:params.name,url};
  }
  epoch(key){return this.store.state.access[key]?.epoch??0;}
  granted(key,epoch){const a=this.store.state.access[key];return a?.status==='authorized' && a.epoch===epoch;}
  async authorize(source,scope,recoverySignal,catalog){
    const key=group(source.id,scope),epoch=this.epoch(key);
    let binding;
    try{
      const decision=await bounded(signal=>source.authorize(scope,{signal}),this.authorizeTimeoutMs,recoverySignal??this.sessionController.signal);
      if(this.#boundSources.has(source.id)){
        binding=bindingOf(()=>decision?.pendingBinding);
        if(!binding)throw new EventError(-32015,'source_unavailable');
      }
    }catch(error){
      // Stopping an optional early recheck leaves the original pause intact.
      if(recoverySignal?.aborted)throw recoverySignal.reason;
      // A trusted scheduling deferral is not an authorization result. It must
      // not persist access or touch subscription failure/backoff state.
      if(isSourceDeferred(error) && !this.storageFault && !this.store.state.session.ended && !this.paused)throw error;
      const diagnostic=this.profile.diagnostics.scanFailure(error,'authorization',this.now()),denied=diagnostic.exception_type==='event_error' && diagnostic.code===-32012;
      await this.exclusive(()=>{
        if(recoverySignal?.aborted)throw recoverySignal.reason;
        this.#pendingGrants.delete(key);
        this.store.state.access[key]={epoch:this.epoch(key)+1,status:denied?'denied':'unavailable'};
        for(const sub of this.store.state.subscriptions.filter(s=>s.source===source.id && s.scope===scope)){
          sub.blocked||=denied;this.profile.coverage.openCoverageGap(sub,source,diagnostic,this.now());sub.failures++;
          sub.lastFailure=diagnostic;delete sub.lastRecoveredAt;
          sub.readRetryAt=this.now()+this.profile.diagnostics.scanRetryDelay(diagnostic,sub.failures);
        }this.persist();
      });
      const failure=new EventError(denied?-32012:-32015,denied?'access_denied':'source_unavailable');
      // A failed first enrollment has no subscription on which to retain scan
      // diagnostics. Return only our fixed categories so the audit proxy can
      // preserve that failure without its reader output or callback details.
      failure.data={...failure.data,source:source.id,diagnostic};throw failure;
    }
    // Only already-granted, unbound scopes that finished authorization
    // together in this list may share a write. Close the group at queue
    // entry. Never reuse a completed write or cross another queued operation.
    if(!binding && !recoverySignal && catalog?.[catalogOwner]===this && this.granted(key,epoch)){
      if(!catalog.saving || catalog.tail!==this.queue){
        // This branch changes no engine state, so it needs no rollback
        // snapshot. Preserve queue order, the storage fence and revalidation.
        const saving=this.#enqueue(async()=>{
          this.checkSession();
          if(catalog.saving===saving)catalog.saving=null;
          this.#commit(()=>this.store.save({verifyUnchanged:true}));
        });
        catalog.saving=saving;catalog.tail=this.queue;
      }
      await catalog.saving;
      this.checkSession();
      if(!this.granted(key,epoch))throw new EventError(-32012,'access_changed');
      return epoch;
    }
    return this.exclusive(()=>{
      if(recoverySignal?.aborted)throw recoverySignal.reason;
      if(this.epoch(key)!==epoch)throw new EventError(-32012,'access_changed');
      // A fresh same-scope authorization is evidence that an authorization
      // outage has ended. Make its next scan eligible, but do not call it
      // recovered or clear failures until the snapshot actually commits.
      if(this.store.state.access[key]?.status==='unavailable'){
        for(const sub of this.store.state.subscriptions){
          if(sub.source===source.id && sub.scope===scope && !sub.blocked && sub.failures>0 &&
             sub.lastFailure?.stage==='authorization' && sub.readRetryAt>this.now())sub.readRetryAt=this.now();
        }
      }
      if(binding){
        this.#pendingGrants.set(key,{binding});
        if(catalog?.[catalogOwner]===this)catalog.bindings.set(key,binding);
      }
      this.store.state.access[key]={epoch,status:'authorized'};this.persist();return epoch;
    });
  }
  // Automatic due scans only. Persist the failed authorization first. A
  // source can suggest an earlier recheck but can never grant access itself.
  async authorizePoll(source,scope,plan){
    const key=group(source.id,scope),prior=this.epoch(key);
    let observe;
    try{observe=source.beginAuthorizationRecovery?.(scope);}catch{} // Optional scheduling hint.
    try{return await this.authorize(source,scope);}
    catch(original){
      const diagnostic=original?.data?.diagnostic;
      if(typeof observe!=='function'||original?.data?.reason!=='source_unavailable'||
         diagnostic?.stage!=='authorization'||!diagnostic.at)throw original;
      const current=()=>!this.storageFault && !this.paused && !this.scansQuiesced && !this.deferScans() &&
        this.epoch(key)===prior+1 && this.store.state.access[key]?.status==='unavailable' &&
        plan.subscriptions.every(({id,generation})=>{
          const s=this.active(id,generation);
          return s && !s.blocked && !s.baselinePending && s.failures===1 &&
            s.lastFailure?.at===diagnostic.at && s.lastFailure.stage==='authorization' &&
            s.readRetryAt>this.now();
        });
      if(!current())throw original;
      const recoverySignal=AbortSignal.any([this.sessionController.signal,this.recoveryController.signal]);
      let ready=false;
      try{
        ready=await bounded(signal=>observe({diagnostic,signal}),Math.min(20000,this.authorizeTimeoutMs),recoverySignal);
      }catch{} // Preserve the first failure and its ordinary retry deadline.
      if(ready!==true||!current())throw original;
      return this.authorize(source,scope,recoverySignal);
    }
  }
  async list(){
    try{this.checkSession();}catch(e){if(e.data?.reason==='session_ended')return{events:[]};throw e;}
    // Starting scoped checks together lets the reader share its in-flight
    // login/inventory reads even when those reads exceed the cache lifetime.
    // Each scope still completes the same authorization and epoch checks.
    const bindings=new Map(),catalog={[catalogOwner]:this,bindings};
    const checked=await Promise.all([...this.sources.values()].map(async s=>{
      const requested=[...s.scopes];
      const results=await Promise.allSettled(requested.map(scope=>this.authorize(s,scope,undefined,catalog)));
      return{s,requested,results};
    }));
    const check=()=>this.#catalog(checked,bindings);
    const result=check();
    catalogChecks.set(result,check);
    return result;
  }
  #catalog(checked,bindings){
    this.checkSession();
    // A slow peer can outlive another scope's successful check. Revalidate
    // each result against its own access epoch when assembling the catalog.
    const events=[],gaps=[];let firstFailure;
    for(const {s,requested,results} of checked){
      const scopes=[],failures=[];
      for(let i=0;i<results.length;i++){
        const result=results[i];
        // A newer failure can fence this request before its own successful
        // check commits. Distinguish current unavailability from denial.
        const granted=result.status==='fulfilled';
        const changed=!granted && result.reason instanceof EventError &&
          result.reason.code===-32012 && result.reason.data?.reason==='access_changed';
        if(granted || changed){
          const scope=requested[i],key=group(s.id,scope);
          if(this.sources.get(s.id)!==s || !s.scopes.includes(scope))continue;
          if(granted && this.granted(key,result.value) && (!this.#boundSources.has(s.id) ||
             bindings.has(key) && this.#pendingGrants.get(key)?.binding===bindings.get(key)))scopes.push(scope);
          else if(this.store.state.access[key]?.status==='unavailable'){
            const error=new EventError(-32015,'source_unavailable');
            error.data.source=s.id;failures.push(error);
          }
        }
        else if(result.reason.code===-32012)continue;
        else if(result.reason instanceof EventError && result.reason.code===-32015 && result.reason.data?.reason==='source_unavailable' && result.reason.data?.source===s.id)failures.push(result.reason);
        else throw result.reason;
      }
      if(failures.length){gaps.push(`source_unavailable:${s.id}`);firstFailure??=failures[0];}
      if(!scopes.length)continue;
      for(const variant of variants(s))events.push({name:name(s,variant),description:`Observed ${s.id} ${s.recordType} ${variant==='changed'?s.changeKind??'created or modified, distinguished by payload change_type':variant}; scoped baseline and bounded coverage. No replay or disappearance/cancellation inference.`,delivery:['webhook'],
        inputSchema:{type:'object',properties:{[s.scopeKey]:{type:'string',enum:scopes}},required:[s.scopeKey],additionalProperties:false},
        payloadSchema:{type:'object',properties:{source:{type:'string',const:s.id},[s.scopeKey]:{type:'string'},record_id:{type:'string'},version:{type:'string'},change_type:{type:'string',...(variant==='changed'?{enum:s.changeKind?[s.changeKind]:[...CHANGES]}:{const:variant})},observed_at:{type:'string',format:'date-time'},...(s.lateObservation?{late:{type:'boolean',const:true}}:{}),...Object.fromEntries((s.contextKeys??[]).map(key=>[key,{type:'string'}]))},required:dataKeys(s),additionalProperties:false}});
    }
    if(!events.length && firstFailure)throw firstFailure;
    return{events,...(gaps.length?{_meta:{source_catalog_gaps:gaps}}:{})};
  }
  active(id,generation){this.checkSession();return this.store.state.subscriptions.find(s=>s.id===id && s.generation===generation && s.expires>this.now());}
  async subscribe(params,{signal}={}){
    this.checkSession();const key=this.key(params),source=this.sources.get(key.source);
    if(params.cursor!=null)throw new EventError(-32602,'replay_unsupported');
    const ttl=params.ttlMs??this.maxTtlMs;
    if(!Number.isSafeInteger(ttl) || ttl<=0)throw new EventError(-32602,'invalid_ttl');
    signingKey(params.delivery.secret);
    if(this.pendingCreates>=LIMITS.subscriptions)throw new EventError(-32015,'subscription_request_limit');
    const renewal=this.store.state.subscriptions.find(s=>s.id===key.id && s.expires>this.now());
    const enrollment=!renewal,accessKey=group(key.source,key.scope);
    const reauthorize=!renewal || renewal.blocked || this.store.state.access[accessKey]?.status==='denied';
    if(enrollment)this.pendingEnrollments++;
    const ticket=this.tickets.get(key.id)??{version:0,count:0};ticket.count++;this.pendingCreates++;this.tickets.set(key.id,ticket);
    const cancellation=ticket.version;
    try{
      if(signal?.aborted)throw new EventError(-32014,'request_cancelled');
      // Renewing a live callback lease retains observation state; it grants no
      // source access. Reads/delivery still authorize independently. Lease-only
      // renewal cannot undo revocation or revive an expired generation. A blocked
      // subscription must first restore source authorization and prove callback
      // ownership before it can recover its retained lifetime.
      const epoch=reauthorize?await this.authorize(source,key.scope):this.epoch(accessKey),candidate={...key,secret:params.delivery.secret};
      if(signal?.aborted)throw new EventError(-32014,'request_cancelled');
      await verifyCallback(candidate,this.post,this.now());
      return await this.exclusive(()=>{
        if(signal?.aborted)throw new EventError(-32014,'request_cancelled');
        if(ticket.version!==cancellation)throw new EventError(-32014,'subscription_cancelled');
        this.prune();const existing=this.store.state.subscriptions.find(s=>s.id===key.id);
        if(renewal){
          const live=existing;
          if(!live || live.generation!==renewal.generation || live.expires<=this.now())throw new EventError(-32014,'subscription_expired');
        }
        if(reauthorize){
          if(!this.granted(accessKey,epoch))throw new EventError(-32012,'access_changed');
        }else if(existing.blocked || this.epoch(accessKey)!==epoch || this.store.state.access[accessKey]?.status==='denied')throw new EventError(-32012,'access_changed');
        if(!existing && this.store.state.subscriptions.length>=LIMITS.subscriptions)throw new EventError(-32015,'subscription_limit');
        if(!existing)this.enrollmentSettlesAt=this.now()+this.enrollmentQuietMs;
        const sub=existing?structuredClone(existing):{...key,generation:randomUUID(),records:{},baselinePending:true,sequence:0,pending:[],failures:0,nextPoll:0};
        if(existing && sub.secret!==candidate.secret){sub.previousSecret=sub.secret;sub.rotateUntil=this.now()+300000;}
        sub.secret=candidate.secret;sub.configRevision=(existing?.configRevision??0)+1;sub.blocked=false;
        sub.expires=Math.min(this.now()+Math.min(ttl,this.maxTtlMs),this.store.state.session.expiresAt??Infinity);
        this.store.state.subscriptions=this.store.state.subscriptions.filter(s=>s.id!==sub.id);this.store.state.subscriptions.push(sub);this.persist();
        return{id:sub.id,refreshBefore:new Date(sub.expires).toISOString(),cursor:null,truncated:false};
      });
    }finally{ticket.count--;this.pendingCreates--;if(enrollment){this.pendingEnrollments--;this.enrollmentSettlesAt=this.now()+this.enrollmentQuietMs;}if(!ticket.count)this.tickets.delete(key.id);}
  }
  unsubscribe(params){
    const key=this.key(params,{retired:true});
    try{this.checkSession();}catch(e){if(e.data?.reason==='session_ended')return Promise.resolve({});return Promise.reject(e);}
    return this.exclusive(()=>{
      if(this.scansQuiesced && this.store.state.subscriptions.some(s=>s.id===key.id && s.pending.length))throw new EventError(-32015,'outbox_drain_required');
      const ticket=this.tickets.get(key.id);if(ticket)ticket.version++;
      this.store.state.subscriptions=this.store.state.subscriptions.filter(s=>s.id!==key.id);this.persist();return{};
    });
  }
  status(){
    try{this.checkSession();}catch(e){if(!['session_ended','service_paused'].includes(e.data?.reason) && !this.storageFault)throw e;}
    this.refreshScanLeases();
    const subs=this.store.state.subscriptions.filter(s=>s.expires>this.now() || this.scansQuiesced && s.pending.length>0);
    return{operational_history:this.history.status(),source_pause_history:this.history.pauses.status(),...(this.dispositionStatus?{dispositions:this.dispositionStatus()}:{}),scans_quiesced:this.scansQuiesced,drain_blocked_by_expired_lease:this.scansQuiesced && subs.some(s=>s.expires<=this.now() && s.pending.length>0),enabled:!this.store.state.session.ended && !this.paused,session_expires_at:this.store.state.session.expiresAt===null?null:new Date(this.store.state.session.expiresAt).toISOString(),storage:this.storageFault?'uncertain_restart_required':'available',
      sources:[...this.sources.values()].map(s=>{const selected=subs.filter(sub=>sub.source===s.id),access=s.scopes.map(scope=>this.store.state.access[group(s.id,scope)]?.status??'unknown');
        return{source:s.id,contract:s.contract,subscription_state:selected.some(sub=>sub.expires>this.now())?'active':'no_active_subscription',subscriptions:selected.length,pending:selected.reduce((n,x)=>n+x.pending.length,0),dead_letters:selected.reduce((n,x)=>n+x.pending.filter(p=>p.dead).length,0),
          access:[...new Set(access)],coverage:selected.some(x=>this.profile.coverage.hasCoverageGap(x,s))?'gap_review_required':'bounded_observation',coverage_gaps:this.profile.coverage.coverageGapStatus(selected,s),paused:selected.some(x=>x.blocked || x.readRetryAt>this.now()) || access.some(x=>['denied','unavailable'].includes(x)),diagnostics:scanDiagnostics(selected),scan_freshness:scanFreshness(selected,this.now()),...observationCounts(s,selected),...(this.readerDiagnostics?this.readerDiagnostics(s.id,selected):{})};})};
  }
  tick(){
    if(!this.sourceJobs.size || this.now()-this.deliveryBudgetResetAt>=60000){
      this.deliveryBudget.remaining=LIMITS.deliveries;this.deliveryBudgetResetAt=this.now();
    }
    // All new jobs enqueue their global prunes consecutively, before any
    // source plan. Share only this tick's successful idle commit.
    const sweep={prepared:false};
    return Promise.all([...this.sources.values()].map(source=>this.#startSourceJob(source,undefined,undefined,sweep)));
  }
  // Deadline wakes use the same owner and remaining delivery budget as a
  // regular sweep. Only a regular tick replenishes that budget.
  runSourceJob(source,manual,deadlineRetry){
    return this.#startSourceJob(source,manual,deadlineRetry);
  }
  #startSourceJob(source,manual,deadlineRetry,sweep,wake){
    const active=this.sourceJobs.get(source.id);
    if(active)return active;
    const job=this.#pollAndDeliver(source,this.deliveryBudget,manual,deadlineRetry,sweep,wake).finally(()=>{
      this.sourceJobs.delete(source.id);
      this.onSourceIdle?.(source);
    });
    this.sourceJobs.set(source.id,job);return job;
  }
  // Host-only control. A verified change signal requests a fresh observation.
  // It carries no records or authorization. A busy/deferred caller must retain
  // the signal upstream and retry. Periodic scans remain the fallback.
  async wakeSource(id,scope){
    this.checkSession();
    const source=this.sources.get(id);
    if(!source || !source.scopes.includes(scope))throw new EventError(-32602,'invalid_source_scope');
    if(this.sourceJobs.has(id))return {outcome:'busy'};
    const wake={scope,outcome:'deferred'};
    await this.#startSourceJob(source,undefined,undefined,undefined,wake);
    return {outcome:wake.outcome};
  }
  // Operator-only. A stale handle cannot requeue a new enrollment, revive an
  // expired authorization, or manufacture a replacement event.
  deadLetters(){
    this.checkSession();
    return this.store.state.subscriptions.filter(s=>s.expires>this.now()).flatMap(s=>
      s.pending.filter(item=>item.dead).map(item=>({
        id:s.id,generation:s.generation,revision:s.configRevision,eventId:item.event.eventId,
        attempts:item.attempts
      })));
  }
  redriveDelivery({id,generation,revision,eventId}){
    return this.exclusive(()=>{
      const sub=this.active(id,generation);
      if(!sub || sub.configRevision!==revision)throw new EventError(-32014,'stale_subscription');
      if(this.scansQuiesced || sub.blocked || this.store.state.access[group(sub.source,sub.scope)]?.status!=='authorized')
        throw new EventError(-32015,'delivery_unavailable');
      const item=sub.pending.find(item=>item.event.eventId===eventId && item.dead===true);
      if(!item)throw new EventError(-32602,'not_dead_letter');
      delete item.dead;delete item.failure;
      item.attempts=0;item.nextAttempt=this.now();
      this.persist();
      return {redriven:1};
    });
  }
  retrySource(request,recordIntent){
    if(typeof recordIntent!=='function')return Promise.reject(new EventError(-32015,'source_retry_durable_intent_required'));
    const source=this.sources.get(request.source);
    if(!source)return Promise.reject(new EventError(-32015,'source_retry_scope_mismatch'));
    if(this.sourceJobs.has(source.id))return Promise.reject(new EventError(-32015,'source_retry_busy'));
    // Reserve the same source job synchronously so an automatic tick or another
    // operator request cannot race this one normal authorized scan.
    return this.runSourceJob(source,{request,recordIntent});
  }
  // Let a serial enrollment burst finish before body scans occupy the reader.
  // Authorization, callback verification and unsubscribe retain their deadlines.
  deferScans(){return this.enrollmentQuietMs>0 && (this.pendingEnrollments>0 || this.now()<this.enrollmentSettlesAt);}
  #scanFailed(sub,source,error,stage,cancelled=false){
    const diagnostic=this.profile.diagnostics.scanFailure(error,stage,this.now());
    this.profile.coverage.openCoverageGap(sub,source,diagnostic,this.now());
    if(cancelled)return;
    sub.failures++;
    sub.lastFailure=diagnostic;delete sub.lastRecoveredAt;
    sub.readRetryAt=this.now()+this.profile.diagnostics.scanRetryDelay(diagnostic,sub.failures);
  }
  async #pollAndDeliver(source,budget,manual,deadlineRetry,sweep,wake){
    await this.exclusive(()=>{
      const idle=!!sweep && !this.scansQuiesced && !this.store.state.subscriptions.some(s=>s.pending.length);
      const changed=this.prune();
      // Recheck ownership even between consecutive prunes. Delivery, drain,
      // manual retry and deadline wakes keep every preflight write.
      if(idle && sweep.prepared && !changed && this.store.lease)
        this.#commit(()=>this.store.lease.assertHeld());
      else this.persist();
      if(sweep)sweep.prepared=idle;
    });
    // Only specific local ingestion failures allow an existing outbox to
    // drain. Every attempt still uses the scope's current authorization epoch.
    const drainable=sub=>source.independentSubscriptions && sub?.lastFailure?.stage==='snapshot' &&
      sub.lastFailure.code===-32015 && source.allowPendingRetry?.(sub.lastFailure.reason)===true;
    const dueAt=scope=>Math.min(...this.store.state.subscriptions.filter(s=>s.source===source.id && s.scope===scope && !s.blocked && s.expires>this.now()).map(s=>s.failures>0?(s.readRetryAt??0):Math.max(s.nextPoll,s.readRetryAt??0)));
    const scopes=sweep && source.scopes.length>1 && this.#boundSources.has(source.id)
      ?pressureOrder(source,this.store.state.subscriptions,this.now()):source.scopes;
    const attempts=new Map(scopes.map(scope=>[scope,0]));
    const retryReady=scope=>this.store.state.subscriptions.some(s=>s.source===source.id && s.scope===scope && !s.blocked && s.expires>this.now() && s.failures>0 && s.readRetryAt<=this.now());
    // A transient failure can become retry-eligible while another scope scans.
    // Revisit it once within this sweep, preserving the site's serial reader.
    let manualResult;
    for(let visit=0;visit<(manual||deadlineRetry||wake?1:source.scopes.length*2);visit++){
      const candidates=wake?[wake.scope]:manual?[manual.request.scope]:scopes.filter(scope=>attempts.get(scope)===0 || attempts.get(scope)===1 && retryReady(scope));
      const scope=candidates.sort((a,b)=>Number(retryReady(b))-Number(retryReady(a)) || dueAt(a)-dueAt(b))[0];
      if(scope===undefined)break;attempts.set(scope,attempts.get(scope)+1);
      const key=group(source.id,scope);
      const plan=await this.#exclusive(()=>{
        if(manual){retryTarget(this,manual.request);manual.recordIntent();}
        if(this.deferScans() || wake && this.scansQuiesced)return{enrollmentPending:true};
        const eligible=this.store.state.subscriptions.filter(s=>s.source===source.id && s.scope===scope && s.expires>this.now() && !s.blocked);
        const subs=eligible.filter(s=>manual || !(s.readRetryAt>this.now()));
        const deliveryOnly=eligible.filter(s=>!subs.includes(s) && drainable(s) &&
          s.pending.some(p=>!p.dead && p.nextAttempt<=this.now())).map(({id,generation})=>({id,generation}));
        if(deadlineRetry && (this.scansQuiesced || !subs.some(deadlineRetry)))return null;
        if(!subs.length && !deliveryOnly.length)return null;
        // A blocked callback is ineligible. Backoff defers only its own
        // enrollment. Do not acknowledge the upstream signal for that peer.
        const waiting=wake && this.store.state.subscriptions.some(s=>s.source===source.id && s.scope===scope &&
          s.expires>this.now() && !s.blocked && s.readRetryAt>this.now());
        const due=subs.length>0 && !this.scansQuiesced && (!!wake || manual || subs.some(s=>s.nextPoll<=this.now() || s.failures>0));
        if(!due && !deliveryOnly.length && !subs.some(s=>s.pending.some(p=>!p.dead && p.nextAttempt<=this.now())))return null;
        return{due,waiting,deliveryOnly,subscriptions:subs.map(s=>{
          const recovery=due?this.profile.coverage.coverageRecoveryGap(s,source):undefined;
          return{id:s.id,generation:s.generation,baselinePending:s.baselinePending,records:structuredClone(s.records),checkpoint:structuredClone(s.checkpoint),
            ...(recovery?{coverageRecovery:{start:recovery.start,reason:recovery.reason}}:{}),
            ...(s.observationHistory?{observationHistory:structuredClone(s.observationHistory)}:{}),pendingRecordIds:s.pending.map(p=>p.event.data.record_id)};
        })};
      },sweep && {source:source.id,scope});if(plan?.enrollmentPending)return;if(!plan)continue;
      let snapshot,failedSubscriptions,epoch,grant,pressure,stage='authorization';
      const scanStarted=this.now();
      // Never infer this condition from a diagnostic string. Record and byte
      // limits, invalid checkpoints and source errors do not unlock delivery.
      let pendingLimit,generated=0;
      const currentGrant=()=>grant && grant===this.#pendingGrants.get(key);
      const bound=checkpoint=>currentGrant() &&
        bindingOf(()=>source.pendingBinding(scope,structuredClone(checkpoint)))===grant.binding;
      try{
        epoch=this.scansQuiesced?this.epoch(key):
          !manual && plan.due && attempts.get(scope)===1 && source.beginAuthorizationRecovery
            ?await this.authorizePoll(source,scope,plan):await this.authorize(source,scope);
        if(!this.granted(key,epoch))continue;
        if(this.deferScans() || wake && this.scansQuiesced)return;
        if(!this.scansQuiesced)grant=this.#pendingGrants.get(key);
        stage='snapshot';
        if(manual&&manual.request.expires_at<=this.now())throw new EventError(-32015,'source_retry_request_expired');
        if(plan.due && !this.scansQuiesced)snapshot=await this.leasedSnapshot(source,scope,plan,key,epoch);
        if(snapshot){
          stage='checkpoint';
          // Only an explicitly independent adapter may report per-enrollment
          // failures. Ordinary source snapshots remain all-or-nothing.
          const partial=source.independentSubscriptions===true && snapshot.complete===false &&
            snapshot.failures instanceof Map && snapshot.failures.size>0 &&
            [...snapshot.failures.keys()].every(id=>plan.subscriptions.some(s=>s.id===id) &&
              !Object.hasOwn(snapshot.bySubscription??{},id) && !Object.hasOwn(snapshot.checkpoints??{},id));
          if((!partial && (snapshot.complete!==true || source.independentSubscriptions && snapshot.failures!==undefined)) || !snapshot.bySubscription || !snapshot.checkpoints)
            throw new EventError(-32015,'source_scan_uncertain');
          if(partial)failedSubscriptions=snapshot.failures;
          const committed=await this.exclusive(()=>{
            // A concurrent enrollment can supersede this decision without
            // revoking the scope. Defer, never penalize the new generation.
            if(!this.granted(key,epoch) || grant && !currentGrant() || wake && this.scansQuiesced)return;
            if(manual&&(this.scansQuiesced||manual.request.expires_at<=this.now()))return;
            const diagnosticReports=[];let committedCount=0;
            for(const identity of plan.subscriptions){
              const sub=this.active(identity.id,identity.generation);if(!sub || sub.blocked)continue;
              if(partial && snapshot.failures.has(sub.id)){
                const error=snapshot.failures.get(sub.id);
                if(!isSourceDeferred(error))this.#scanFailed(sub,source,error,'snapshot');
                continue;
              }
              const previousCheckpoint=sub.checkpoint;
              const records=snapshot.bySubscription[sub.id],checkpoint=snapshot.checkpoints[sub.id];this.validateRecords(records);
              for(const r of records)if(r.late!==undefined && (!source.lateObservation || r.late!==true) || !keys(r.context??{},source.contextKeys??[]) || (source.contextKeys??[]).some(key=>!id(r.context[key])) || r.initialize!==undefined && typeof r.initialize!=='boolean')throw new EventError(-32015,'invalid_source_observation');
              if(!checkpoint || typeof checkpoint!=='object' || Array.isArray(checkpoint) || checkpoint.contract!==source.contract || Buffer.byteLength(JSON.stringify(checkpoint))>65536)throw new EventError(-32015,'invalid_source_checkpoint');
              // A smaller subsequent page must not let an account switch
              // overwrite the old binding or unlock a previously held outbox.
              if(this.#boundSources.has(source.id) && (!bound(checkpoint) || !sub.baselinePending && !bound(previousCheckpoint)))
                throw new EventError(-32015,'invalid_source_checkpoint');
              if(sub.baselinePending && source.firstObservation==='emit')sub.baselinePending=false;
              if(sub.baselinePending){sub.records=Object.fromEntries(records.map(r=>[r.id,r.version]));sub.baselinePending=false;}
              else for(const r of records){
                if(r.version===null && Object.hasOwn(sub.records,r.id) && sub.records[r.id]!==null)continue;
                if(Object.hasOwn(sub.records,r.id) && sub.records[r.id]===r.version)continue;
                const initializing=sub.records[r.id]===null,change=Object.hasOwn(sub.records,r.id)?'modified':'created';
                sub.records[r.id]=r.version;if(initializing || r.initialize===true || r.version===null || !accepts(source,sub.name,change))continue;
                const observed=new Date(this.now()).toISOString(),sequence=++sub.sequence;
                const event={eventId:'evt_'+digest([sub.id,sub.generation,r.id,sequence,r.version]),name:sub.name,timestamp:observed,
                  data:{source:source.id,[source.scopeKey]:scope,record_id:r.id,version:r.version,change_type:change,observed_at:observed,...(r.context??{}),...(r.late?{late:true}:{})},cursor:null};
                sub.pending.push({event,attempts:0,nextAttempt:0});generated++;
              }
              if(snapshot.retainRecordIds?.[sub.id]!==undefined){
                if(source.retention!=='observed_window_and_pending_v1')throw new EventError(-32015,'invalid_source_checkpoint');
                const keep=snapshot.retainRecordIds[sub.id];
                if(!Array.isArray(keep) || keep.length>MAX_SUBSCRIPTION_RECORDS || keep.some(key=>!id(key)) || new Set(keep).size!==keep.length)throw new EventError(-32015,'invalid_source_checkpoint');
                const retained=new Set([...keep,...sub.pending.map(p=>p.event.data.record_id)]);
                sub.records=Object.fromEntries(Object.entries(sub.records).filter(([key])=>retained.has(key)));
              }
              if(snapshot.warnings?.[sub.id]===true)this.profile.coverage.openCoverageGap(sub,source,{reason:'observed_coverage_gap',stage:'snapshot'},this.now(),{requiresReconciliation:true});
              else this.profile.coverage.reconcileCoverageGap(sub,source,{previousCheckpoint,checkpoint,snapshot},this.now());
              if(sub.failures>0 && sub.lastFailure)sub.lastRecoveredAt=new Date(this.now()).toISOString();
              if(snapshot.observationHistories!==undefined || sub.observationHistory!==undefined){
                const history=snapshot.observationHistories?.[sub.id];
                if(!source.validateObservationHistory || !history)throw new EventError(-32015,'invalid_source_checkpoint');
                source.validateObservationHistory(history);
                sub.observationHistory=structuredClone(history);
              }
              sub.checkpoint=structuredClone(checkpoint);sub.nextPoll=this.now()+source.pollMs;sub.failures=0;delete sub.readRetryAt;
              sub.lastSuccessfulScanAt=new Date(this.now()).toISOString();sub.lastScanDurationMs=Math.min(86400000,Math.max(0,this.now()-scanStarted));
              committedCount++;
              if(source.checkpointCommitted)diagnosticReports.push({previousCheckpoint:structuredClone(previousCheckpoint),checkpoint:structuredClone(sub.checkpoint),committedAt:this.now()});
            }
            // Reject an oversized observation while exclusive() can still roll
            // it back. Leave room for failure diagnostics and queued retries.
            if(snapshot.observationHistories && Buffer.byteLength(JSON.stringify(this.store.state))>MAX_STATE_BYTES-65536)
              throw new EventError(-32015,'state_budget_exhausted');
            this.budget(()=>{
              const error=new EventError(-32015,'state_budget_exhausted');
              if(!snapshot.observationHistories && Buffer.byteLength(JSON.stringify(this.store.state))>MAX_STATE_BYTES-65536)return error;
              pendingLimit=error;return error;
            });
            this.persist();
            // Diagnostic sidecars observe only DURABLE checkpoints. They never
            // authorize records or interfere with queued notification delivery.
            for(const report of diagnosticReports)try{source.checkpointCommitted(report);}catch{process.stderr.write('Checkpoint diagnostics unavailable\n');}
            if(wake && !plan.waiting && committedCount===plan.subscriptions.length)wake.outcome='committed';
            return committedCount>0;
          });

          // A scope retry must never report full recovery or deny a durable
          // peer commit when only a subset of the independent reads succeeded.
          if(manual){
            if(partial && committed)manualResult={outcome:'failed',reason:'source_retry_partial_commit'};
            else if(partial && committed===false && [...failedSubscriptions.values()].some(error=>!isSourceDeferred(error)))manualResult={outcome:'failed',reason:'source_retry_scan_failed'};
            else manualResult={outcome:committed?'committed':'not_committed'};
          }
        }
      }catch(error){
        if(manual)manualResult={outcome:'failed',reason:'source_retry_scan_failed'};
        if(this.storageFault || this.store.state.session.ended || this.paused)throw error;
        if(manual&&error?.data?.reason==='source_retry_request_expired'){
          manualResult={outcome:'not_committed',reason:'source_retry_request_expired'};continue;
        }
        // Trusted scheduling preserves the plan as-is: no failure/backoff,
        // checkpoint/watermark advancement, pending delivery or event creation.
        if(isSourceDeferred(error))continue;
        if(epoch===undefined || !this.granted(key,epoch))continue; // Authorization already persisted its failure/backoff.
        const operatorCancellation=this.scansQuiesced && ['source_cancelled','reader_cancelled'].includes(error?.data?.reason);
        await this.exclusive(()=>{
          if(!this.granted(key,epoch) || grant && !currentGrant())return;
          if(pendingLimit && error===pendingLimit && currentGrant() && !this.scansQuiesced){
            // exclusive() already restored the entire pre-scan state. Only
            // successful reads may prove continuity with that durable state.
            pressure=plan.subscriptions.filter(({id,generation})=>{
              const sub=this.active(id,generation);
              if(!sub || sub.blocked || sub.baselinePending || failedSubscriptions?.has(id) ||
                 sub.source!==source.id || sub.scope!==scope || !sub.pending.some(p=>!p.dead))return false;
              return bound(sub.checkpoint) && bound(snapshot.checkpoints[id]);
            });
          }
          for(const identity of plan.subscriptions){const sub=this.active(identity.id,identity.generation);if(!sub)continue;
            if(pressure && failedSubscriptions?.has(sub.id)){
              const failure=failedSubscriptions.get(sub.id);
              if(!isSourceDeferred(failure))this.#scanFailed(sub,source,failure,'snapshot');
              continue;
            }
            this.#scanFailed(sub,source,error,stage,operatorCancellation);
            // Retry the atomic batch on a later normal sweep. Never persist a
            // permit or use an old diagnosis to bypass fresh source checks.
            if(pressure && (pressure.length || generated<=LIMITS.pending)){
              // Capacity can be held by another scope. Back off when there
              // is no local work to drain, without touching that other scope.
              const delay=pressure.length?60000:60000*2**Math.min(5,sub.failures-1);
              sub.readRetryAt=Math.min(sub.readRetryAt,this.now()+delay);
            }
          }this.persist();
        });if(!operatorCancellation && !pressure?.length)continue;
      }
      const order=pressure??[...plan.deliveryOnly,...plan.subscriptions];
      const attemptsByPeer=new Map();
      let allowance=Infinity;
      if(pressure){
        // Rotate across sweeps too. A restart may interrupt this loop, so use
        // the already durable failure count, never a new delivery cursor.
        const round=Math.max(...pressure.map(p=>this.active(p.id,p.generation)?.failures??1))-1;
        const others=this.store.state.subscriptions.filter(s=>(s.source!==source.id || s.scope!==scope) &&
          !s.blocked && s.expires>this.now() && s.pending.some(p=>!p.dead && p.nextAttempt<=this.now()));
        allowance=Math.max(1,Math.floor(LIMITS.deliveries*order.length/(order.length+others.length)));
        order.push(...order.splice(0,pressureStart(order.length,allowance,round)));
      }
      const maySend=sub=>sub && !sub.blocked && this.granted(key,epoch) &&
        (!this.#boundSources.has(source.id) || !this.scansQuiesced && bound(sub.checkpoint)) &&
        (pressure || !(sub.readRetryAt>this.now()) || drainable(sub));
      for(const identity of order){
        if(failedSubscriptions?.has(identity.id) && (isSourceDeferred(failedSubscriptions.get(identity.id)) ||
          !drainable(this.active(identity.id,identity.generation))))continue;
        const attempted=attemptsByPeer.get(identity)??new Set();
        while(budget.remaining>0 && allowance>0){
          const prepared=await this.exclusive(()=>{
            if(budget.remaining<=0)return null;
            const sub=this.active(identity.id,identity.generation);
            if(!maySend(sub))return null;
            const item=sub.pending.find(p=>!p.dead && p.nextAttempt<=this.now() && !attempted.has(p.event.eventId));
            if(!item)return null;budget.remaining--;
            return{eventId:item.event.eventId,body:JSON.stringify(item.event)};
          });if(!prepared)break;
          const sub=this.active(identity.id,identity.generation);
          if(!maySend(sub))break;
          const revision=sub.configRevision;attempted.add(prepared.eventId);
          // A publisher can interlock the lease after a delivery was selected.
          try{this.store.lease?.assertHeld();}catch{this.failStorage();}
          let response;
          try{if(Buffer.byteLength(prepared.body)>262144)throw new Error();response=await this.post(sub.url,signedHeaders(sub,prepared.eventId,prepared.body,this.now()),prepared.body);}
          catch{response={status:0,ok:false};}
          await this.exclusive(()=>{
            const current=this.active(identity.id,identity.generation);if(!current)return;
            const item=current.pending.find(p=>p.event.eventId===prepared.eventId);if(!item)return;
            // The callback URL is part of the subscription identity. Key
            // rotation at the same verified receiver retains a positive ACK,
            // while stale failures cannot suspend its renewed configuration.
            if(!response.ok && current.configRevision!==revision){item.nextAttempt=this.now();this.persist();return;}
            item.attempts++;
            if(response.ok){
              // Retain only acknowledged event metadata before removing the
              // outbox item. A failed durable receipt write leaves it retryable.
              this.retainDelivery?.(current,item.event,new Date(this.now()).toISOString());
              current.pending=current.pending.filter(p=>p!==item);
            }
            else if(response.status===410){current.blocked=true;current.deliveryFailure='callback_gone';}
            else if(response.status===413 || (response.status>=400 && response.status<500 && ![408,429].includes(response.status)) || item.attempts>=8){item.dead=true;item.failure='delivery_failed';}
            else {const now=this.now();item.nextAttempt=now+deliveryRetryDelay(response,item.attempts,now);}
            this.persist();
            if(response.ok)this.history.acknowledged(current);
          });
          if(pressure){
            // Spend the same shared budget one attempt per eligible peer per round.
            allowance--;attemptsByPeer.set(identity,attempted);order.push(identity);break;
          }
        }
      }
    }
    return manual?manualResult??{outcome:'not_committed',reason:'source_retry_not_committed'}:undefined;
  }
}
