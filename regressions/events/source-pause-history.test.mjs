import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,writeFileSync,mkdirSync} from 'node:fs';
import {join} from 'node:path';
import {setup,record} from './helpers.mjs';

test('a pause history storage fault leaves recovery and the older history available',async t=>{
 const h=setup(t);await h.engine.subscribe(h.params());await h.engine.tick();
 mkdirSync(join(h.directory,'source-pause-history.json'),{mode:0o700});
 const previous=h.source.authorize;h.source.authorize=async()=>{throw Error('PRIVATE');};h.advance(60000);await h.engine.tick();
 h.source.authorize=previous;h.advance(3600000);await h.engine.tick();
 assert.equal(h.engine.status().source_pause_history.storage,'unavailable');
 assert.equal(h.engine.status().operational_history.storage,'available');assert.ok(h.engine.status().operational_history.entries.some(e=>e.kind==='source_recovered'));
 assert.equal(h.store.state.subscriptions[0].failures,0);
});

test('malformed saved pause entries are dropped without leaking text or disabling later observations',async t=>{
 const h=setup(t);
 const entry={at:new Date(h.now()).toISOString(),source:'synthetic',subscription:'a'.repeat(64),
  kind:'source_paused',stage:'authorization',reason:'reader_unavailable',reader_deadline:null};
 writeFileSync(join(h.directory,'source-pause-history.json'),JSON.stringify({schema:1,entries:[
  entry,{...entry,reason:'PRIVATE'},{...entry,reader_deadline:{owner:'PRIVATE'}},{...entry,extra:'PRIVATE'}]}),{mode:0o600});
 h.restart();assert.deepEqual(h.engine.status().source_pause_history.entries,[entry]);assert.equal(h.engine.status().source_pause_history.storage,'available');
});

test('callback disappearance and verified callback renewal do not manufacture a source incident',async t=>{
 const h=setup(t,{post:async(_url,_headers,body)=>JSON.parse(body).type==='verification'?{ok:true,status:200,body}:{ok:false,status:410}});
 await h.engine.subscribe(h.params());await h.engine.tick();
 h.rows([record('fixture-receipt','v1')]);h.advance(60000);await h.engine.tick();
 assert.equal(h.store.state.subscriptions[0].blocked,true);
 await h.engine.subscribe(h.params());assert.equal(h.store.state.subscriptions[0].blocked,false);
 const status=h.engine.status();
 assert.ok(status.operational_history.entries.some(e=>e.kind==='callback_gone'));
 assert.deepEqual(status.source_pause_history.entries,[]);
});

test('a busy pause journal preserves more than 512 recent transitions across restart and writes',t=>{
 const h=setup(t);const path=join(h.directory,'source-pause-history.json');
 const pause={source:'synthetic',subscription:'a'.repeat(64),kind:'source_paused',stage:'authorization',reason:'reader_deadline_exceeded',
  reader_deadline:{owner:'reader_timer',phase:'execution',queue_ms:65000,run_ms:65000,shared_wait_ms:null,kill_signal_sent:true}};
 const entries=Array.from({length:4096},(_,i)=>({...pause,at:new Date(h.now()-13*86400000+i).toISOString()}));
 writeFileSync(path,JSON.stringify({schema:1,entries}),{mode:0o600});
 h.restart();
 const status=h.engine.status().source_pause_history;
 assert.equal(status.storage,'available');assert.equal(status.retained_entries,4096);assert.equal(status.omitted_entries,4064);
 assert.deepEqual(status.entries,entries.slice(-32));assert.ok(Buffer.byteLength(JSON.stringify(status))<16384);
 const next={...pause,at:new Date(h.now()).toISOString()};
 h.engine.history.pauses.observe([next]);
 assert.deepEqual(JSON.parse(readFileSync(path,'utf8')).entries,[...entries.slice(1),next]);
 h.restart();assert.deepEqual(h.engine.status().source_pause_history.entries.at(-1),next);
});
