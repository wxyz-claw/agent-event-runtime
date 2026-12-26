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
  observation.value='conflict';observation.cursor='pos2';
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
  assert.doesNotMatch(readFileSync(join(dir,'state.json'),'utf8')+sent.join(''),/fabricated-original-id|fabricated-content|fabricated-new-id|conflict/);
});

async function pair(t,read,{contract='source_emitted',predicate}={}){
  const dir=mkdtempSync(join(tmpdir(),'events-isolation-'));
  const store=new EventStore(dir),sent=[];
  t.after(()=>{store.close();rmSync(dir,{recursive:true,force:true});});
  const now=Date.UTC(2026,1,1);
  const source=observationSource({id:'feed',scopeKey:'project',scopes:['demo'],pollMs:60000,contract,predicate,
    async authorize(){},read:async(_,context)=>read(context)});
  const catalog=createCatalog([{id:source.id,recordType:source.recordType,
    failures:[...source.failures,failureLane(['temporary_outage'],['temporary_outage'],{temporary_outage:45000})]}]);
  const engine=new EventEngine({store,owner:'demo',sources:[source],profile:createProfile(catalog),now:()=>now,
    post:async(url,_headers,body)=>{
      if(JSON.parse(body).type==='verification')return {ok:true,body};
      sent.push(url);
      return url.includes('gone.')?{ok:false,status:410}:{ok:true,status:200};
    }});
  const subscribe=async receiver=>(await engine.subscribe({name:'feed.'+source.recordType+'.changed',arguments:{project:'demo'},
    delivery:{mode:'webhook',url:'https://'+receiver+'.example.test',secret:'whsec_'+randomBytes(32).toString('base64')}})).id;
  return {subscribe,engine,now,sent,dir,store,sub:id=>store.state.subscriptions.find(s=>s.id===id),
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
