import {createCatalog,failureLane} from '../../src/events-mcp/catalog.mjs';
import {createProfile} from '../../src/events-mcp/profile.mjs';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {EventStore} from '../../src/events-mcp/store.mjs';
import {EventEngine} from '../../src/events-mcp/engine.mjs';
import {randomBytes} from 'node:crypto';
import {EventError} from '../../src/events-mcp/webhook.mjs';
import {digest} from '../../src/events-mcp/hash.mjs';

const failures=[failureLane(['reader_unavailable','reader_contract_invalid','observed_coverage_gap','reader_cancelled','reader_deadline_exceeded','records_changed_during_scan','continuity_unverified','checkpoint_anchor_missing','pagination_metadata_required','account_disconnected'],['reader_unavailable','reader_deadline_exceeded'])];
export const fixtureProfile=createProfile(createCatalog([{id:'synthetic',recordType:'record',failures}]));
export const SECRET='whsec_'+randomBytes(32).toString('base64');
export const SECRET2='whsec_'+randomBytes(32).toString('base64');
export const record=(id,value)=>({id,version:value===null?null:digest(value)});
export const deferred=()=>{let resolve,reject;const promise=new Promise((a,b)=>{resolve=a;reject=b;});return{promise,resolve,reject};};
export function setup(t,{post,sources,profile,sourceTimeoutMs,authorizeTimeoutMs,enrollmentQuietMs,retainDelivery,sessionMs=7200000,maxTtlMs=7200000,startAt=Date.UTC(2026,9,2)}={}){
  const directory=mkdtempSync(join(tmpdir(),'isolated-events-test-'));let time=startAt;let rows=[];
  const source=syntheticSource({startedAt:time,now:()=>time,observe:scope=>scope==='alpha'?structuredClone(rows):[]});
  const deliveries=[];
  const transport=post??(async(_url,headers,body)=>{const message=JSON.parse(body);if(message.type==='verification')return{status:200,ok:true,body};deliveries.push({headers,body,event:message});return{status:200,ok:true,body:'{}'};});
  let store,engine;
  const open=()=>{store=new EventStore(directory);engine=new EventEngine({store,owner:'fixture-owner',sources:sources??[source],profile,post:transport,now:()=>time,maxTtlMs,sessionMs,sourceTimeoutMs,authorizeTimeoutMs,enrollmentQuietMs,retainDelivery});};
  open();t.after(()=>{store.close();rmSync(directory,{recursive:true,force:true});});
  return{get store(){return store;},get engine(){return engine;},directory,source,deliveries,now:()=>time,
    advance:ms=>{time+=ms;},rows:value=>{rows=value;},restart:()=>{store.close();open();},
    params:(change='created',scope='alpha',secret=SECRET)=>({name:'synthetic.record.'+change,arguments:{scope_id:scope},delivery:{mode:'webhook',url:'https://receiver.example.test',secret},ttlMs:7200000})};
}

export function syntheticSource({startedAt,now=Date.now,observe}={}) {
  if(!Number.isSafeInteger(startedAt) && typeof startedAt!=='function')throw new Error('synthetic_start_required');
  const records=scope=>{
    if(scope!=='alpha')return[];
    const elapsed=now()-(typeof startedAt==='function'?startedAt():startedAt);
    return Array.from({length:Math.max(0,Math.min(14,Math.floor(elapsed/120000)))},(_,i)=>({id:`fixture-${i+1}`,version:digest(['nonprivate-fixture',i+1,elapsed<(i+1)*120000+60000?'created':'modified'])}));
  };
  return{failures,id:'synthetic',recordType:'record',scopeKey:'scope_id',scopes:['alpha','beta'],pollMs:60000,contract:'complete_synthetic_snapshot_v1',
    async authorize(scope){if(!['alpha','beta'].includes(scope))throw new EventError(-32012,'scope_forbidden');},
    async snapshot(scope,{subscriptions}){
      if(!['alpha','beta'].includes(scope))throw new EventError(-32012,'scope_forbidden');
      const rows=observe?await observe(scope):records(scope);
      return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(s=>[s.id,rows])),
        checkpoints:Object.fromEntries(subscriptions.map(s=>[s.id,{contract:'complete_synthetic_snapshot_v1'}]))};
    }};
}
