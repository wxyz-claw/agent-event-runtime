import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {join} from 'node:path';
import {setup,record} from './helpers.mjs';

test('quiet baseline diagnostics observe the durable commit without another read or notification',async t=>{
 const h=setup(t),observed=[];
 const snapshot=h.source.snapshot;
 let reads=0;
 h.rows([record('initial','v1')]);
 h.source.snapshot=(...args)=>{reads++;return snapshot(...args);};
 h.source.checkpointCommitted=report=>observed.push({report,
  saved:JSON.parse(readFileSync(join(h.directory,'state.json'),'utf8')).subscriptions[0].checkpoint});
 await h.engine.subscribe(h.params());await h.engine.tick();
 assert.equal(observed.length,1);
 assert.deepEqual(observed[0].saved,observed[0].report.checkpoint);
 assert.equal(observed[0].report.previousCheckpoint,undefined);
 assert.equal(reads,1);assert.equal(h.deliveries.length,0);
});

test('failed persistence cannot report a committed baseline',async t=>{
 const h=setup(t),observed=[];
 h.source.checkpointCommitted=report=>observed.push(report);
 await h.engine.subscribe(h.params());
 h.store.save=()=>{throw Error('synthetic persistence failure');};
 await assert.rejects(h.engine.tick());
 assert.equal(observed.length,0);assert.equal(h.deliveries.length,0);
});
