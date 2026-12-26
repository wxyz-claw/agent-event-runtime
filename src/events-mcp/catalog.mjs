// Failure labels a source or its reader lane may report. `reasons` are the
// fixed labels allowed into saved diagnostics; `transient` is the subset that
// retries on the short one/two/four/eight minute schedule; `delays` pins an
// exact retry delay for a label.
const lane=(reasons,transient=[],delays={})=>Object.freeze({reasons:Object.freeze(reasons),transient:Object.freeze(transient),delays:Object.freeze(delays)});

export const CORE_FAILURES=lane([
 'unclassified','scope_forbidden','scope_revoked','source_cancelled','source_deadline_exceeded','source_budget_exhausted','source_scan_uncertain',
 'invalid_source_observation','invalid_source_checkpoint','state_budget_exhausted','snapshot_scope_required',
 // A pinned reader file changed since deployment. Transient: refreshing the
 // pins and restarting must resume the source on the short schedule.
 'deployment_pin_mismatch','observation_unavailable','observation_incomplete','observation_unknown',
],['source_deadline_exceeded','deployment_pin_mismatch','observation_unavailable','observation_incomplete','observation_unknown']);

// Receipt rules. `fields` are the extra identity fields a source adds to the
// common receipt; `valid` checks a stored receipt's shape; `fromEvent` builds
// the extras from a delivered event (throwing refuses the receipt); `bound`
// says whether a receipt still matches the subscription's committed
// checkpoint; `listable` is the extra filter events_read_deliveries applies.
const receipt=({fields=[],valid=()=>true,fromEvent=()=>({}),bound=()=>true,listable=()=>true}={})=>Object.freeze({fields:Object.freeze(fields),valid,fromEvent,bound,listable});
const define=definition=>Object.freeze({health:true,operational:true,receipt:receipt(),failures:[],nativeProvider:null,...definition,continuityProofs:Object.freeze([...(definition.continuityProofs??[])]),failures:Object.freeze([CORE_FAILURES,...(definition.failures??[])])});

export {lane as failureLane,receipt as receiptRule,define as defineSource};

// Each host owns an independent catalog. Only trusted composition code supplies
// declarations. Source identifiers in requests never cause module loading.
export function createCatalog(declarations=[],{reserved=[]}={}){
  const SOURCE_CATALOG=declarations.map(define);
  const byId=new Map(SOURCE_CATALOG.map(entry=>[entry.id,entry]));
  if(byId.size!==SOURCE_CATALOG.length)throw new Error('duplicate_catalog_source');

  const catalogEntry=source=>byId.get(source)??null;
  // Derived views are indexed from explicit reviewed declarations only. No module
  // loading, filesystem discovery or runtime request can register an integration.
  const RECEIPT_SOURCES=[],HEALTH_TRACKED_SOURCES=[],OPERATIONAL_SOURCES=[];
  const FAILURE_REASONS=new Set(),TRANSIENT_FAILURE_REASONS=new Set(),FAILURE_DELAYS={};
  const retryPolicies=new Map();
  const receiptRules=source=>byId.get(source)?.receipt??null;
  const eventNames=source=>{const entry=byId.get(source);return entry?['created','modified','changed'].map(change=>`${entry.id}.${entry.recordType}.${change}`):[];};
  const catalogEntries=()=>[...byId.values()];
  function validate(entry){
   const policies=new Map(retryPolicies);
   if(!/^[a-z][a-z0-9-]{0,31}$/.test(entry.id)||!/^[a-z][a-z0-9_]{0,31}$/.test(entry.recordType))throw new Error('invalid_catalog_source');
   if(reserved.includes(entry.id)||entry.kind!==undefined&&entry.kind!=='observed_source'||entry.lifecycle!==undefined&&entry.lifecycle!=='observed_changes')throw new Error('invalid_catalog_source_profile');
   if(entry.continuityProofs.length>8||new Set(entry.continuityProofs).size!==entry.continuityProofs.length||entry.continuityProofs.some(proof=>typeof proof!=='string'||!/^[a-z][a-z0-9_]{0,63}$/.test(proof)))throw new Error('invalid_catalog_continuity_proofs');
   if(entry.receipt&&(entry.receipt.fields.length>8||new Set(entry.receipt.fields).size!==entry.receipt.fields.length||entry.receipt.fields.some(field=>!/^[a-z][A-Za-z0-9]{0,31}$/.test(field))))throw new Error('invalid_catalog_receipt_fields');
   if(entry.receipt?.fields.some(field=>['eventId','subscriptionId','generation','source','scope','recordId','version','changeType','observedAt','confirmedAt','proof','eventName'].includes(field)))throw new Error('reserved_catalog_receipt_field');
   for(const l of entry.failures){
    if(l.reasons.some(reason=>typeof reason!=='string'||!/^[a-z][a-z0-9_]{0,95}$/.test(reason))||[...l.transient,...Object.keys(l.delays)].some(reason=>!l.reasons.includes(reason))||Object.values(l.delays).some(delay=>!Number.isSafeInteger(delay)||delay<1||delay>3600000))throw new Error('catalog_failure_lane_invalid');
    for(const [reason,delay] of Object.entries(l.delays))if(Object.hasOwn(FAILURE_DELAYS,reason)&&FAILURE_DELAYS[reason]!==delay)throw new Error('catalog_failure_delay_conflict');
    for(const reason of l.reasons){
     const policy=JSON.stringify([l.transient.includes(reason),l.delays[reason]??null]);
     if(policies.has(reason)&&policies.get(reason)!==policy)throw new Error('catalog_failure_retry_conflict');
     policies.set(reason,policy);
    }
   }
  }
  function index(entry){
   if(entry.receipt)RECEIPT_SOURCES.push(entry.id);
   if(entry.health)HEALTH_TRACKED_SOURCES.push(entry.id);
   if(entry.operational)OPERATIONAL_SOURCES.push(entry.id);
   for(const l of entry.failures){for(const reason of l.reasons){FAILURE_REASONS.add(reason);retryPolicies.set(reason,JSON.stringify([l.transient.includes(reason),l.delays[reason]??null]));}for(const reason of l.transient)TRANSIENT_FAILURE_REASONS.add(reason);Object.assign(FAILURE_DELAYS,l.delays);}
  }
  for(const entry of SOURCE_CATALOG){validate(entry);index(entry);}
  // Called by a statically imported, reviewed source declaration (also used by
  // fabricated conformance fixtures). Validation is atomic before any indexing.
  function registerCatalogSource(definition){
   const entry=define(definition);if(byId.has(entry.id))throw new Error('duplicate_catalog_source');validate(entry);byId.set(entry.id,entry);index(entry);return entry;
  }
  return Object.freeze({SOURCE_CATALOG:Object.freeze(SOURCE_CATALOG),
    catalogEntry,receiptRules,eventNames,catalogEntries,registerCatalogSource,
    RECEIPT_SOURCES,HEALTH_TRACKED_SOURCES,OPERATIONAL_SOURCES,
    FAILURE_REASONS,TRANSIENT_FAILURE_REASONS,FAILURE_DELAYS});
}
