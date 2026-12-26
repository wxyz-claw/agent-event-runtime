// Characterization only. A caller cannot infer external process termination
// from scan quiescence. These cases intentionally document that limitation.
import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,deferred} from './helpers.mjs';

test('contract gap: quiesced status and zero scan leases do not await the underlying capture',async t=>{
 const h=setup(t),entered=deferred(),release=deferred(),finished=deferred();let outstanding=0,signal;
 h.source.snapshot=async(_scope,opts)=>{
  outstanding++;signal=opts.signal;entered.resolve();
  try{await release.promise;throw signal.reason;}finally{outstanding--;finished.resolve();}
 };
 await h.engine.subscribe(h.params());
 const work=h.engine.tick();await entered.promise;
 try{
  h.engine.quiesceScans();await work;
  assert.equal(h.engine.status().scans_quiesced,true);
  assert.equal(h.engine.scanLeases.size,0);
  assert.equal(signal.aborted,true);
  assert.equal(outstanding,1);
 }finally{release.resolve();await finished.promise;}
});

test('contract gap: scan quiescence is not persisted across engine restart',t=>{
 const h=setup(t);h.engine.quiesceScans();assert.equal(h.engine.status().scans_quiesced,true);
 const before=structuredClone(h.store.state);h.restart();
 assert.deepEqual(h.store.state,before);assert.equal(h.engine.status().scans_quiesced,false);
});

test('contract gap: source authorization can begin after a quiesced status observation',async t=>{
 const h=setup(t);let captures=0;
 h.source.authorize=async()=>{captures++;};h.engine.quiesceScans();
 assert.equal(h.engine.status().scans_quiesced,true);
 await h.engine.authorize(h.source,'alpha');assert.equal(captures,1);
});
