import test from 'node:test';
import assert from 'node:assert/strict';
import {createCatalog,createProfile,failureLane,EventError} from '../../src/events-mcp/index.mjs';

const label='checkpoint_review_required';
function fixture(){
 const failures=[failureLane([label,'reader_unavailable','offline'],['reader_unavailable'],{offline:900000})];
 const catalog=createCatalog([{id:'fixture',recordType:'record',failures}]);
 const {diagnostics}=createProfile(catalog);
 return {catalog,...diagnostics};
}

test('every declared failure retains its own bounded retry schedule',()=>{
 const {catalog,scanFailure,scanRetryDelay}=fixture();
 for(const reason of catalog.FAILURE_REASONS){
  const diagnostic=scanFailure(new EventError(-32015,reason),'snapshot',0);
  assert.equal(diagnostic.reason,reason);
  for(const count of [1,2,3,5,9]){
   const short=['reader_unavailable','source_deadline_exceeded','deployment_pin_mismatch'].includes(reason);
   const expected=reason==='offline'?900000:short?Math.min(900000,60000*2**(count-1)):Math.min(3600000,900000*2**count);
   assert.equal(scanRetryDelay(diagnostic,count),expected,reason);
  }
 }
 assert.equal(scanFailure(new EventError(-32015,'not_declared'),'snapshot',0).reason,'unclassified');
});

test('a conflicting extension cannot partially register or change another retry policy',()=>{
 const {catalog,scanRetryDelay}=fixture();
 for(const [reason,transient,delays] of [[label,[label],{}],['reader_unavailable',[],{}],[label,[],{[label]:1}]]){
  const failures=[failureLane(['unpublished',reason],transient,delays)];
  assert.throws(()=>catalog.registerCatalogSource({id:'conflict',recordType:'build',failures}),/catalog_failure_retry_conflict/);
  assert.equal(catalog.catalogEntry('conflict'),null);
  assert.equal(catalog.FAILURE_REASONS.has('unpublished'),false);
  assert.deepEqual(catalog.RECEIPT_SOURCES,['fixture']);
 }
 assert.equal(scanRetryDelay({reason:label},1),1800000);
 assert.equal(scanRetryDelay({reason:'reader_unavailable'},1),60000);
});
