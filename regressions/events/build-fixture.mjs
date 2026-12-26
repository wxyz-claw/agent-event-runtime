import {digest} from '../../src/events-mcp/hash.mjs';
import {EventError,failureLane} from '../../src/events-mcp/index.mjs';
const ID=value=>typeof value==='string'&&/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/.test(value);
const CONTRACT='build_status_snapshot_v1';
const fail=reason=>new EventError(-32015,reason);
const version=build=>digest([build.job,build.status,build.commit]);
export const buildSource=reader=>({
   failures:[failureLane(['build_status_reader_unavailable','build_status_contract_invalid'],['build_status_reader_unavailable'])],id:'build-status',recordType:'build',scopeKey:'pipeline_id',scopes:['main'],pollMs:60000,contract:CONTRACT,contextKeys:['job_id'],
   async authorize(scope,{signal}={}){if(signal?.aborted)throw fail('source_cancelled');let allowed;try{allowed=await reader.allowed(scope);}catch{throw fail('build_status_reader_unavailable');}if(!allowed)throw new EventError(-32012,'scope_forbidden');},
   async snapshot(scope,{subscriptions,signal}={}){
    if(signal?.aborted)throw fail('source_cancelled');let builds;
    try{builds=await reader.list(scope);}catch{throw fail('build_status_reader_unavailable');}
    if(!Array.isArray(builds)||builds.some(build=>!ID(build?.id)||!/^job-[0-9]{1,9}$/.test(build.job)))throw fail('build_status_contract_invalid');
    const records=builds.map(build=>({id:build.id,version:version(build),context:{job_id:build.job}})),checkpoint={contract:CONTRACT,jobs:Object.fromEntries(builds.map(build=>[build.id,build.job]))};
    return{complete:true,bySubscription:Object.fromEntries(subscriptions.map(sub=>[sub.id,records])),checkpoints:Object.fromEntries(subscriptions.map(sub=>[sub.id,checkpoint]))};
   }});
