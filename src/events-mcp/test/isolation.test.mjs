import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync, readFileSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {randomBytes} from 'node:crypto';
import {EventEngine, EventError, EventStore, SourceDeferredError, SourceRetryControl, failureFingerprint, submitRetry, createCatalog, createProfile, failureLane, observationSource} from '../index.mjs';

test('host failure categories do not leak between catalogs in one process',()=>{
  const a=createCatalog([{id:'alpha',recordType:'task',failures:[failureLane(['demo_failure'],['demo_failure'])]}]);
  const b=createCatalog([{id:'beta',recordType:'task'}]);
  const error=new EventError(-32015,'demo_failure');
  assert.equal(createProfile(a).diagnostics.scanFailure(error,'snapshot',0).reason,'demo_failure');
  assert.equal(createProfile(b).diagnostics.scanFailure(error,'snapshot',0).reason,'unclassified');
  assert.equal(b.catalogEntry('alpha'),null);
  assert.equal(b.FAILURE_REASONS.has('observation_unavailable'),false);
});

test('conflicting occurrences and partial scans preserve the committed cursor through restart',async t=>{
  const dir=mkdtempSync(join(tmpdir(),'occurrences-'));
  let now=Date.UTC(2026,1,1),store,engine;
  t.after(()=>{store?.close();rmSync(dir,{recursive:true,force:true});});
  const sent=[],cursors=[];
  const observation={contract:'source_emitted',version:1,authority:'authoritative',coverage:'complete',
    source_event_id:'fabricated-original-id',value:'fabricated-content',cursor:'pos1'};
  const source=observationSource({id:'build',scopeKey:'project',scopes:['example'],pollMs:60000,contract:'source_emitted',
    async authorize(){},async read(_scope,{checkpoint}){cursors.push(checkpoint);return observation;}});
  function open(){
    store?.close();
    store=new EventStore(dir);
    engine=new EventEngine({store,owner:'demo',sources:[source],now:()=>now,sessionMs:null,maxTtlMs:86400000,
      post:async(_url,_headers,body)=>{
        if(JSON.parse(body).type==='verification')return {ok:true,body};
        sent.push(body);return {ok:true,status:200};
      }});
  }
  open();
  await engine.subscribe({name:'build.occurrence.created',arguments:{project:'example'},
    delivery:{mode:'webhook',url:'https://example.test',secret:'whsec_'+randomBytes(32).toString('base64')}});
  const wake=()=>engine.wakeSource('build','example');
  assert.equal((await wake()).outcome,'committed');
  const state=()=>store.state.subscriptions[0];
  const good=structuredClone(state().checkpoint);
  open();await wake();
  assert.equal(sent.length,1);
  observation.value='fabricated-conflicting-body';observation.cursor='pos2';
  assert.equal((await wake()).outcome,'deferred');
  assert.deepEqual(state().checkpoint,good);
  open();now=state().readRetryAt;
  observation.source_event_id='fabricated-new-id';observation.coverage='partial';
  assert.equal((await wake()).outcome,'deferred');
  assert.deepEqual(state().checkpoint,good);
  now=state().readRetryAt;observation.coverage='complete';
  assert.equal((await wake()).outcome,'committed');
  assert.equal(sent.length,2);
  assert.deepEqual(cursors,[null,'pos1','pos1','pos1','pos1']);
  assert.doesNotMatch(readFileSync(join(dir,'state.json'),'utf8')+sent.join(''),/fabricated-original-id|fabricated-content|fabricated-new-id|fabricated-conflicting-body/);
});

async function pair(t,read,{contract='source_emitted',predicate,sourceTimeoutMs,post,authorize=async()=>{}}={}){
  const dir=mkdtempSync(join(tmpdir(),'events-isolation-'));
  const store=new EventStore(dir),sent=[];
  t.after(()=>{store.close();rmSync(dir,{recursive:true,force:true});});
  let now=Date.UTC(2026,1,1);
  const source=observationSource({id:'feed',scopeKey:'project',scopes:['demo'],pollMs:60000,contract,predicate,
    authorize,read:async(_,context)=>read(context)});
  const catalog=createCatalog([{id:source.id,recordType:source.recordType,
    failures:[...source.failures,failureLane(['temporary_outage'],['temporary_outage'],{temporary_outage:45000})]}]);
  const engine=new EventEngine({store,owner:'demo',sources:[source],sourceTimeoutMs,profile:createProfile(catalog),now:()=>now,
    post:async(url,_headers,body)=>{
      if(JSON.parse(body).type==='verification')return {ok:true,body};
      sent.push(url);
      if(post)return post(body);
      return url.includes('gone.')?{ok:false,status:410}:{ok:true,status:200};
    }});
  const subscribe=async receiver=>(await engine.subscribe({name:'feed.'+source.recordType+'.changed',arguments:{project:'demo'},
    delivery:{mode:'webhook',url:'https://'+receiver+'.example.test',secret:'whsec_'+randomBytes(32).toString('base64')}})).id;
  return {subscribe,engine,now,sent,dir,store,advance:ms=>{now+=ms;},sub:id=>store.state.subscriptions.find(s=>s.id===id),
    wake:()=>engine.wakeSource('feed','demo')};
}
const occurrence=value=>({version:1,contract:'source_emitted',coverage:'complete',authority:'authoritative',
  source_event_id:'same',cursor:'position-'+value,value});

test('one occurrence conflict freezes only that enrollment and the eligible peer keeps receiving wakes',async t=>{
  let value=1;
  const f=await pair(t,()=>occurrence(value));
  const first=await f.subscribe('one');await f.wake();
  const good=structuredClone(f.sub(first).checkpoint);
  const second=await f.subscribe('two');value=2;
  assert.equal((await f.wake()).outcome,'deferred');
  assert.deepEqual(f.sub(first).checkpoint,good);
  assert.equal(f.sub(first).failures,1);
  assert.equal(f.sub(second).failures,0);
  assert.equal(f.sub(second).checkpoint.observation_source.cursor,'position-2');
  assert.equal(f.sent.length,2);
  const third=await f.subscribe('three');
  await f.wake();
  assert.equal(f.sub(third).failures,0);
  assert.equal(f.sent.length,3);
});

test('a blocked receiver does not veto another subscription wake',async t=>{
  const f=await pair(t,()=>occurrence(1));
  const gone=await f.subscribe('gone');await f.wake();
  assert.ok(f.sub(gone).blocked);
  await f.subscribe('healthy');
  assert.equal((await f.wake()).outcome,'committed');
  assert.equal(f.sent.length,2);
});

test('a real deferral leaves retry state untouched while a declared transient reason keeps its delay',async t=>{
  let waiting;
  const f=await pair(t,({subscriptionId})=>{
    if(subscriptionId===waiting)throw new SourceDeferredError();
    throw new EventError(-32015,'temporary_outage');
  });
  waiting=await f.subscribe('waiting');const retry=await f.subscribe('retry');
  await f.wake();
  assert.equal(f.sub(waiting).failures,0);
  assert.equal(f.sub(waiting).coverageGaps,undefined);
  assert.equal(f.sub(retry).lastFailure.reason,'temporary_outage');
  assert.equal(f.sub(retry).readRetryAt,f.now+45000);
});

for(const scenario of ['throw','partial','unknown'])test('short bounded retry for '+scenario+' without accepting a cursor',async t=>{
  const f=await pair(t,()=>{
    if(scenario==='throw')throw Error('fixture-private-reader-text');
    return {contract:'durable_ready',version:1,coverage:scenario==='partial'?'partial':'complete',
      authority:'authoritative',cursor:'unaccepted',value:{}};
  },{contract:'durable_ready',predicate:{path:'/ready',equals:true}});
  const id=await f.subscribe('reader');
  await f.wake();
  assert.equal(f.sub(id).lastFailure.reason,{
    throw:'observation_unavailable',partial:'observation_incomplete',unknown:'observation_unknown'
  }[scenario]);
  assert.equal(f.sub(id).readRetryAt,f.now+60000);
  assert.equal(f.sub(id).checkpoint,undefined);
  assert.equal(f.sent.length,0);
  assert.doesNotMatch(JSON.stringify(f.engine.status()),/fixture-private-reader-text|unaccepted/);
});


test('a mixed manual retry records the partial durable commit without claiming recovery',async t=>{
  let failed, retry=false;
  const f=await pair(t,({subscriptionId})=>{
    if(subscriptionId===failed)throw new EventError(-32015,'temporary_outage');
    const row=occurrence(retry?2:1);
    return {...row,source_event_id:retry?'next':'same'};
  });
  const one=await f.subscribe('one'),two=await f.subscribe('two');
  await f.wake();
  failed=one;
  await f.wake();
  assert.equal(f.sub(one).failures,1);
  const request={operation_id:'retry_'+'1'.repeat(32),source:'feed',scope:'demo',
    failure_fingerprint:failureFingerprint(f.store.state,'feed','demo'),expires_at:f.now+60000};
  const control=new SourceRetryControl(f.engine);
  submitRetry(f.dir,request,f.now);retry=true;
  const receipt=await control.process();
  assert.equal(f.sub(one).failures,2);
  assert.equal(f.sub(one).checkpoint.observation_source.cursor,'position-1');
  assert.equal(f.sub(two).checkpoint.observation_source.cursor,'position-2');
  assert.equal(f.sent.length,3);
  assert.equal(receipt.state,'failed');
  assert.equal(receipt.reason,'source_retry_partial_commit');
  assert.deepEqual(new SourceRetryControl(f.engine).receipt(request.operation_id),receipt);
  assert.equal(submitRetry(f.dir,request,f.now).duplicate,true);
});


test('a full occurrence ledger freezes only its owner without evicting replay evidence',async t=>{
  const f=await pair(t,()=>occurrence(1));
  const full=await f.subscribe('full'),healthy=await f.subscribe('healthy');
  const records=Object.fromEntries(Array.from({length:2000},(_,i)=>[i.toString(16).padStart(64,'0'),'a'.repeat(64)]));
  f.sub(full).records=structuredClone(records);
  assert.equal((await f.wake()).outcome,'deferred');
  assert.equal(f.sub(full).lastFailure.reason,'state_budget_exhausted');
  assert.deepEqual(f.sub(full).records,records);
  assert.equal(f.sub(full).checkpoint,undefined);
  assert.equal(f.sub(healthy).failures,0);
  assert.equal(f.sub(healthy).checkpoint.observation_source.cursor,'position-1');
  assert.deepEqual(f.sent,['https://healthy.example.test/']);
});

test('a stalled read is aborted before the scan deadline and both healthy peers commit',{timeout:5000},async t=>{
  t.mock.timers.enable({apis:['setTimeout']});
  t.mock.method(performance,'now',()=>0);
  let stalled,aborted=false;
  const f=await pair(t,({subscriptionId,signal})=>{
    if(subscriptionId!==stalled)return occurrence(1);
    return new Promise((_,reject)=>{
      signal.addEventListener('abort',()=>{
        aborted=true;
        reject(signal.reason);
      },{once:true});
      t.mock.timers.tick(700);
    });
  },{sourceTimeoutMs:1000});
  const early=await f.subscribe('early');
  stalled=await f.subscribe('stalled');
  const late=await f.subscribe('late');
  assert.equal((await f.wake()).outcome,'deferred');
  assert.equal(aborted,true);
  assert.equal(f.sub(stalled).lastFailure.reason,'source_deadline_exceeded');
  assert.equal(f.sub(stalled).checkpoint,undefined);
  for(const id of [early,late]){
    assert.equal(f.sub(id).failures,0);
    assert.equal(f.sub(id).checkpoint.observation_source.cursor,'position-1');
  }
  assert.equal(f.sent.length,2);
});

test('a tight scan resumes with the first unread peer and keeps its prior cursor',async()=>{
  const seen=[];
  const source=observationSource({id:'feed',scopeKey:'project',scopes:['demo'],pollMs:60000,
    contract:'source_emitted',async authorize(){},async read(_scope,{subscriptionId,checkpoint}){
      seen.push([subscriptionId,checkpoint]);return occurrence(1);
    }});
  const subscriptions=['one','two','three'].map(id=>({id,records:{}}));
  const baseline=await source.snapshot('demo',{subscriptions});
  for(const sub of subscriptions){
    sub.checkpoint=baseline.checkpoints[sub.id];
    const [row]=baseline.bySubscription[sub.id];
    sub.records[row.id]=row.version;
  }
  seen.length=0;
  let permits=1;
  const scan=()=>source.snapshot('demo',{subscriptions,readWithinBudget:operation=>{
    if(permits--<=0)throw new SourceDeferredError();
    return operation();
  }});
  const first=await scan();
  assert.equal(first.complete,false);
  assert.deepEqual([...first.failures.keys()],['two','three']);
  assert.deepEqual(Object.keys(first.checkpoints),['one']);
  permits=1;await scan();
  permits=1;await scan();
  assert.deepEqual(seen,[['one','position-1'],['two','position-1'],['three','position-1']]);
});


test('a peer consuming the shared budget defers a shortened read and gives it the next turn',async t=>{
  t.mock.timers.enable({apis:['setTimeout']});
  let elapsed=0;
  t.mock.method(performance,'now',()=>elapsed);
  const seen=[];
  const f=await pair(t,({subscriptionId,signal})=>{
    seen.push(subscriptionId);
    if(seen.length===1){elapsed+=550;t.mock.timers.tick(550);}
    if(seen.length===2)return new Promise((_,reject)=>{
      signal.addEventListener('abort',()=>reject(signal.reason),{once:true});
      elapsed+=350;t.mock.timers.tick(350);
    });
    return occurrence(1);
  },{sourceTimeoutMs:1000});
  const a=await f.subscribe('a'),b=await f.subscribe('b');
  assert.equal((await f.wake()).outcome,'deferred');
  assert.equal(f.sub(a).failures,0);
  assert.equal(f.sub(b).failures,0);
  assert.equal(f.sub(b).checkpoint,undefined);
  assert.equal(f.sub(b).readRetryAt,undefined);
  assert.equal((await f.wake()).outcome,'committed');
  assert.deepEqual(seen,[a,b,b,a]);
  assert.equal(f.sent.length,2);
});

for(const kind of ['capacity','conflict','denial'])test('pending deliveries during observation backoff respect '+kind,async t=>{
  let reads=0,denied=false;
  const attempts=[];
  const f=await pair(t,()=>{
    reads++;
    const value=occurrence(reads);
    return {...value,source_event_id:kind==='conflict'?'same':String(reads)};
  },{post:body=>{
    attempts.push(JSON.parse(body).eventId);
    return attempts.length<3?{ok:false,status:503}:{ok:true,status:200};
  },authorize:async()=>{if(denied)throw new EventError(-32012,'scope_revoked');}});
  const id=await f.subscribe('pending');
  if(kind!=='conflict')f.sub(id).records=Object.fromEntries(Array.from({length:1999},(_,i)=>[i.toString(16).padStart(64,'0'),'a'.repeat(64)]));
  await f.wake();
  const before=structuredClone(f.sub(id).checkpoint),eventId=f.sub(id).pending[0].event.eventId;
  f.advance(60000);await f.engine.tick();
  assert.deepEqual(attempts,[eventId,eventId]);
  assert.equal(f.sub(id).failures,1);
  denied=kind==='denial';
  f.advance(120000);await f.engine.tick();
  assert.equal(reads,2);
  assert.deepEqual(f.sub(id).checkpoint,before);
  assert.equal(f.sub(id).blocked===true,denied);
  assert.equal(f.sub(id).pending.length,denied?1:0);
  assert.deepEqual(attempts,denied?[eventId,eventId]:[eventId,eventId,eventId]);
});
