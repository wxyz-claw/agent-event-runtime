import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync, readFileSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {randomBytes} from 'node:crypto';
import {EventEngine, EventError, EventStore, createCatalog, createProfile, failureLane, observationSource} from '../index.mjs';

test('host failure categories do not leak between catalogs in one process',()=>{
  const a=createCatalog([{id:'alpha',recordType:'task',failures:[failureLane(['demo_failure'],['demo_failure'])]}]);
  const b=createCatalog([{id:'beta',recordType:'task'}]);
  const error=new EventError(-32015,'demo_failure');
  assert.equal(createProfile(a).diagnostics.scanFailure(error,'snapshot',0).reason,'demo_failure');
  assert.equal(createProfile(b).diagnostics.scanFailure(error,'snapshot',0).reason,'unclassified');
  assert.equal(b.catalogEntry('alpha'),null);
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
