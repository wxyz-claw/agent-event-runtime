// Fabricated fixtures only: temporary owner-only directories, synthetic bytes
// and fabricated child processes. No private state, browser, network or runtime.
// Run: node --test regressions/events/store-recovery.test.mjs.
//
// Scope: durable temp commits, the external bare-PID writer.lock contract and
// the nonempty-directory writer.lease claim that makes stale recovery safe.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import {syncBuiltinESMExports} from 'node:module';
import {spawn} from 'node:child_process';
import {chmodSync,existsSync,lstatSync,mkdirSync,mkdtempSync,readFileSync,readdirSync,rmSync,unlinkSync,writeFileSync} from 'node:fs';
import {randomUUID} from 'node:crypto';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {EventStore} from '../../src/events-mcp/index.mjs';
import {writerLeasePath} from '../../src/events-mcp/writer-lease.mjs';

const DEAD=2147483647; // no such PID on this host
function boundedClose(child, timeoutMs=5000){
  if(child.exitCode!==null || child.signalCode!==null)return Promise.resolve({status:child.exitCode,signal:child.signalCode});
  return new Promise((resolve,reject)=>{
    const finish=(error,result)=>{clearTimeout(timer);child.off('close',onClose);child.off('error',onError);if(error)reject(error);else resolve(result);};
    const onClose=(status,signal)=>finish(null,{status,signal});
    const onError=error=>finish(error);
    const timer=setTimeout(()=>{try{child.kill('SIGKILL');}catch{}finish(new Error('synthetic_child_close_timeout'));},timeoutMs);
    child.once('close',onClose);child.once('error',onError);
  });
}
function waitForText(child, text, timeoutMs=5000){
  return new Promise((resolve,reject)=>{
    let out='';
    const timer=setTimeout(()=>finish(new Error('synthetic_child_ready_timeout')),timeoutMs);
    const onData=chunk=>{out+=chunk;if(out.includes(text))finish();};
    const onExit=(code,signal)=>finish(new Error(`synthetic_child_exited_before_ready:${code??signal}`));
    const onError=error=>finish(error);
    function finish(error){
      clearTimeout(timer);child.stdout.off('data',onData);child.off('exit',onExit);child.off('error',onError);
      if(error)reject(error);else resolve();
    }
    child.stdout.on('data',onData);child.once('exit',onExit);child.once('error',onError);
  });
}
function cleanupChild(child, closed){
  return async()=>{
    if(child.exitCode===null && child.signalCode===null)try{child.kill('SIGKILL');}catch{}
    await closed.catch(()=>{});
  };
}
function fixture(t){
  const directory=mkdtempSync(join(tmpdir(),'synthetic-store-recovery-'));
  t.after(()=>rmSync(directory,{recursive:true,force:true}));
  const lock=join(directory,'writer.lock');
  return{directory,lock,state:join(directory,'state.json'),lease:writerLeasePath(lock)};
}
const tempNames=directory=>readdirSync(directory).filter(name=>/^state\.json\..+\.tmp$/.test(name));
const candidateNames=directory=>readdirSync(directory).filter(name=>name.startsWith('.writer-lease-candidate'));

test('writer.lock stays the original bare decimal PID and the claim is owner-only',t=>{
  // Preserve the public bare-PID lock contract: decimal digits only, with no
  // JSON wrapper, whitespace or trailing newline.
  const f=fixture(t);
  const store=new EventStore(f.directory);
  const raw=readFileSync(f.lock,'utf8');
  assert.equal(raw,String(process.pid));
  assert.match(raw,/^[0-9]+$/);
  assert.equal(Number(raw),process.pid);
  assert.equal(lstatSync(f.lock).mode&0o777,0o600);
  assert.equal(lstatSync(f.lease).isDirectory(),true);
  assert.equal(lstatSync(f.lease).mode&0o777,0o700);
  assert.deepEqual(readdirSync(f.lease),[store.lease.entryName]);
  assert.deepEqual(candidateNames(f.directory),[]);
  store.save();
  store.close();
  assert.equal(existsSync(f.lock),false);
  assert.equal(existsSync(f.lease),false);
});

test('an abandoned legacy state.json.tmp never blocks a later save',t=>{
  const f=fixture(t);
  let store=new EventStore(f.directory);
  store.state.subscriptions=[{marker:'committed'}];
  store.save();store.close();
  writeFileSync(f.state+'.tmp','synthetic partial legacy temp',{mode:0o600});
  writeFileSync(join(f.directory,'state.json.00000000-0000-4000-8000-000000000000.tmp'),'synthetic partial unique temp',{mode:0o600});
  store=new EventStore(f.directory);
  assert.deepEqual(store.state.subscriptions,[{marker:'committed'}]);
  store.state.subscriptions.push({marker:'next'});
  store.save();
  assert.deepEqual(JSON.parse(readFileSync(f.state,'utf8')).subscriptions,[{marker:'committed'},{marker:'next'}]);
  assert.equal(readFileSync(f.state+'.tmp','utf8'),'synthetic partial legacy temp','an abandoned legacy temp is inert, not rewritten');
  assert.deepEqual(tempNames(f.directory),['state.json.00000000-0000-4000-8000-000000000000.tmp']);
  store.close();
});

test('a failed write preserves the last committed state and does not poison later saves',t=>{
  const f=fixture(t);
  const store=new EventStore(f.directory);
  store.state.subscriptions=[{marker:'committed'}];store.save();
  const committed=readFileSync(f.state,'utf8');
  // Exercise the root-safe path on every host. Keep the actual OS denial
  // too when the current user cannot bypass the directory mode.
  const original=fs.openSync,denied=Object.assign(new Error('fabricated denial'),{code:'EACCES'});
  for(const uid of new Set([0,process.getuid()])){
    try{
      if(uid===0){
        fs.openSync=(path,flags,mode)=>{
          if(flags==='wx'&&String(path).startsWith(f.state+'.')&&path.endsWith('.tmp'))throw denied;
          return original(path,flags,mode);
        };
        syncBuiltinESMExports();
      }else chmodSync(f.directory,0o500);
      store.state.subscriptions=[{marker:'uncommitted'}];
      assert.throws(()=>store.save(),error=>uid===0?error===denied:['EACCES','EPERM'].includes(error.code));
      assert.equal(readFileSync(f.state,'utf8'),committed,'the committed file must be untouched');
    }finally{
      if(uid===0){fs.openSync=original;syncBuiltinESMExports();}
      else chmodSync(f.directory,0o700);
    }
  }
  store.state.subscriptions=[{marker:'recovered'}];
  store.save();
  assert.deepEqual(JSON.parse(readFileSync(f.state,'utf8')).subscriptions,[{marker:'recovered'}]);
  assert.deepEqual(tempNames(f.directory),[]);
  store.close();
});

test('a commit that fails after writing its temp removes only that temp',t=>{
  const f=fixture(t);
  const store=new EventStore(f.directory);
  store.state.subscriptions=[{marker:'committed'}];store.save();
  const committed=readFileSync(f.state,'utf8');
  rmSync(f.state);mkdirSync(f.state,{mode:0o700});
  try{
    store.state.subscriptions=[{marker:'uncommitted'}];
    assert.throws(()=>store.save(),error=>Boolean(error.code));
    assert.deepEqual(tempNames(f.directory),[],'the failed attempt must not leave its temp behind');
  }finally{rmSync(f.state,{recursive:true});}
  writeFileSync(f.state,committed,{mode:0o600});
  store.state.subscriptions=[{marker:'after'}];
  store.save();
  assert.deepEqual(JSON.parse(readFileSync(f.state,'utf8')).subscriptions,[{marker:'after'}]);
  store.close();
});

test('a failed exclusive temp open never removes a file it did not create',t=>{
  const f=fixture(t),store=new EventStore(f.directory);
  store.save();
  const committed=readFileSync(f.state,'utf8'),original=fs.openSync;
  let collision;
  fs.openSync=(path,flags,mode)=>{
    if(flags==='wx' && String(path).startsWith(f.state+'.')){
      fs.openSync=original;syncBuiltinESMExports();
      collision=path;
      writeFileSync(path,'synthetic pre-existing temp',{mode:0o600});
      throw Object.assign(new Error('synthetic exclusive-open collision'),{code:'EEXIST'});
    }
    return original(path,flags,mode);
  };
  syncBuiltinESMExports();
  try{
    store.state.subscriptions=[{marker:'not committed'}];
    assert.throws(()=>store.save(),{code:'EEXIST'});
    assert.equal(readFileSync(collision,'utf8'),'synthetic pre-existing temp');
    assert.equal(readFileSync(f.state,'utf8'),committed);
    store.save();
    assert.equal(readFileSync(collision,'utf8'),'synthetic pre-existing temp');
  }finally{
    fs.openSync=original;syncBuiltinESMExports();store.close();
  }
});

test('an active writer excludes a second EventStore until close',t=>{
  const f=fixture(t);
  const first=new EventStore(f.directory);
  assert.equal(readFileSync(f.lock,'utf8'),String(process.pid));
  for(let contender=0;contender<5;contender++)assert.throws(()=>new EventStore(f.directory),{code:'EEXIST'});
  assert.equal(readFileSync(f.lock,'utf8'),String(process.pid),'the live lease must not be replaced');
  assert.deepEqual(readdirSync(f.lease),[first.lease.entryName],'the live claim must not be replaced');
  first.close();
  const second=new EventStore(f.directory);second.close();
  assert.equal(existsSync(f.lock),false);
  assert.equal(existsSync(f.lease),false);
});

test('a proven-dead bare-PID writer.lock is recovered with state preserved',t=>{
  const f=fixture(t);
  writeFileSync(f.state,JSON.stringify({schema:1,subscriptions:[{id:'synthetic',pending:[{event:{marker:'synthetic-outbox'}}]}]}),{mode:0o600});
  writeFileSync(f.lock,String(DEAD),{mode:0o600});
  const store=new EventStore(f.directory);
  assert.deepEqual(store.state.subscriptions,[{id:'synthetic',pending:[{event:{marker:'synthetic-outbox'}}]}]);
  assert.equal(readFileSync(f.lock,'utf8'),String(process.pid));
  store.save();store.close();
  assert.equal(existsSync(f.lock),false);
  assert.equal(existsSync(f.lease),false);
});

test('a malformed, unsafe or symlinked legacy writer.lock still needs an operator',()=>{
  const cases=[
    ['empty',()=>['',0o600]],
    ['non-numeric',()=>['synthetic-not-a-pid',0o600]],
    ['world-readable',()=>[String(process.pid),0o644]]
  ];
  for(const [label,prepare] of cases){
    const directory=mkdtempSync(join(tmpdir(),'synthetic-store-legacy-'));
    try{
      const lock=join(directory,'writer.lock');const [content,mode]=prepare();
      writeFileSync(lock,content,{mode:mode===0o600?0o600:0o600});chmodSync(lock,mode);
      assert.throws(()=>new EventStore(directory),error=>Boolean(error.message),label);
      assert.equal(existsSync(lock),true,label);
      assert.equal(existsSync(join(directory,'writer.lease')),false,label);
    }finally{rmSync(directory,{recursive:true,force:true});}
  }
  const directory=mkdtempSync(join(tmpdir(),'synthetic-store-symlink-'));
  try{
    const lock=join(directory,'writer.lock');
    writeFileSync(join(directory,'synthetic-target'),String(process.pid),{mode:0o600});
    fs.symlinkSync(join(directory,'synthetic-target'),lock);
    assert.throws(()=>new EventStore(directory),error=>Boolean(error.message));
    assert.equal(lstatSync(lock).isSymbolicLink(),true);
  }finally{rmSync(directory,{recursive:true,force:true});}
});

test('save fails closed when its claim is displaced and never commits',t=>{
  const f=fixture(t);
  const store=new EventStore(f.directory);
  store.state.subscriptions=[{marker:'committed'}];store.save();
  const committed=readFileSync(f.state,'utf8');
  unlinkSync(join(f.lease,readdirSync(f.lease)[0]));
  store.state.subscriptions=[{marker:'not committed'}];
  assert.throws(()=>store.save(),/writer_lease_lost/);
  assert.equal(readFileSync(f.state,'utf8'),committed);
  assert.deepEqual(tempNames(f.directory),[]);
  store.close();
});

test('a constructor failure releases only its own lease',t=>{
  const f=fixture(t);
  writeFileSync(f.state,JSON.stringify({schema:2,subscriptions:[]}),{mode:0o600});
  assert.throws(()=>new EventStore(f.directory),/invalid event state/);
  assert.equal(existsSync(f.lock),false);
  assert.equal(existsSync(f.lease),false);
  assert.deepEqual(candidateNames(f.directory),[]);
});

test('a SIGKILLed writer is recovered on restart with its state and outbox retained',{timeout:20000},async t=>{
  const f=fixture(t);
  writeFileSync(f.state,JSON.stringify({schema:1,subscriptions:[{id:'synthetic',pending:[{event:{marker:'synthetic-outbox'}}]}]}),{mode:0o600});
  const storeURL=new URL('../../src/events-mcp/store.mjs',import.meta.url).href;
  const code=[
    `import {EventStore} from ${JSON.stringify(storeURL)};`,
    'const store=new EventStore(process.env.SYNTHETIC_STORE_DIR);',
    'store.state.subscriptions.push({id:"synthetic-second",pending:[{event:{marker:"synthetic-second-outbox"}}]});',
    'store.save();',
    'process.stdout.write("ready\\n");',
    'setInterval(()=>{},1000);'
  ].join('\n');
  const child=spawn(process.execPath,['--input-type=module','-e',code],{env:{SYNTHETIC_STORE_DIR:f.directory},stdio:['ignore','pipe','pipe']});
  const exited=boundedClose(child);
  t.after(cleanupChild(child,exited));
  await waitForText(child,'ready');
  assert.equal(readFileSync(f.lock,'utf8'),String(child.pid));
  child.kill('SIGKILL');
  const result=await exited;
  assert.equal(result.signal,'SIGKILL');
  assert.equal(existsSync(f.lock),true,'an unclean writer leaves its bare-PID lock');
  assert.equal(existsSync(f.lease),true,'an unclean writer leaves its claim for recovery');
  const store=new EventStore(f.directory);
  assert.deepEqual(store.state.subscriptions,[
    {id:'synthetic',pending:[{event:{marker:'synthetic-outbox'}}]},
    {id:'synthetic-second',pending:[{event:{marker:'synthetic-second-outbox'}}]}
  ]);
  assert.equal(readFileSync(f.lock,'utf8'),String(process.pid));
  store.save();store.close();
  assert.equal(existsSync(f.lock),false);
  assert.equal(existsSync(f.lease),false);
});

test('real contenders on a stale lease elect one non-overlapping writer',{timeout:20000},async t=>{
  const f=fixture(t);
  mkdirSync(f.lease,{mode:0o700});
  writeFileSync(join(f.lease,`owner-${DEAD}-${randomUUID()}`),String(DEAD),{mode:0o600});
  writeFileSync(f.lock,String(DEAD),{mode:0o600});
  const storeURL=new URL('../../src/events-mcp/store.mjs',import.meta.url).href;
  const code=[
    `import {EventStore} from ${JSON.stringify(storeURL)};`,
    'let store;',
    'try{store=new EventStore(process.env.SYNTHETIC_STORE_DIR);}catch(error){process.stdout.write(JSON.stringify({held:false,code:error.code})+"\\n");process.exit(0);}',
    'const holdStart=Date.now();',
    'await new Promise(resolve=>setTimeout(resolve,250));',
    'const holdEnd=Date.now();',
    'store.close();',
    'process.stdout.write(JSON.stringify({held:true,pid:process.pid,holdStart,holdEnd})+"\\n");'
  ].join('\n');
  const run=()=>new Promise((resolve,reject)=>{
    const child=spawn(process.execPath,['--input-type=module','-e',code],{env:{SYNTHETIC_STORE_DIR:f.directory},stdio:['ignore','pipe','pipe']});
    let out='',err='',settled=false;
    const finish=(error,result)=>{if(settled)return;settled=true;clearTimeout(timer);if(error)reject(error);else resolve(result);};
    const timer=setTimeout(()=>{try{child.kill('SIGKILL');}catch{}finish(new Error('synthetic_contender_timeout'));},5000);
    child.stdout.on('data',chunk=>{out+=chunk;});child.stderr.on('data',chunk=>{err+=chunk;});
    child.once('error',error=>finish(error));
    child.once('close',status=>{try{if(status!==0)throw new Error('synthetic_contender_failed: '+err.trim());finish(null,JSON.parse(out));}catch(error){finish(error);}});
  });
  const results=await Promise.all([run(),run(),run()]);
  const held=results.filter(result=>result.held).sort((a,b)=>a.holdStart-b.holdStart);
  assert.ok(held.length>=1,'at least one contender must win the stale lease');
  for(let index=1;index<held.length;index++)assert.ok(held[index].holdStart>=held[index-1].holdEnd,'two writers must never overlap');
  for(const result of results)if(!result.held)assert.equal(result.code,'EEXIST');
  assert.equal(existsSync(f.lock),false);
  assert.equal(existsSync(f.lease),false);
});

test('an active writer in another process excludes a second EventStore',{timeout:20000},async t=>{
  const f=fixture(t);
  const storeURL=new URL('../../src/events-mcp/store.mjs',import.meta.url).href;
  const code=[
    `import {EventStore} from ${JSON.stringify(storeURL)};`,
    'const store=new EventStore(process.env.SYNTHETIC_STORE_DIR);',
    // Register cleanup before advertising readiness. Otherwise the parent can
    // deliver SIGTERM while the default handler still applies, the orphaned
    // lease is never released, and the parent's own construction fails EEXIST.
    'const cleanup=()=>{store.close();process.exit(0);};',
    'const ready=()=>{',
    '  if(!process.listeners("SIGTERM").includes(cleanup))throw Error("cleanup_not_installed");',
    '  process.stdout.write(String(process.pid)+"\\n");',
    '};',
    'process.on("SIGTERM",cleanup);',
    'ready();',
    'setInterval(()=>{},1000);'
  ].join('\n');
  const child=spawn(process.execPath,['--input-type=module','-e',code],{env:{SYNTHETIC_STORE_DIR:f.directory},stdio:['ignore','pipe','pipe']});
  const exited=boundedClose(child);
  t.after(cleanupChild(child,exited));
  await waitForText(child,'\n');
  const pid=Number(readFileSync(f.lock,'utf8'));
  assert.equal(pid,child.pid,'lease must name the active fixture writer');
  assert.equal(readFileSync(f.lock,'utf8'),String(pid),'lease must remain the bare writer PID');
  assert.throws(()=>new EventStore(f.directory),{code:'EEXIST'});
  child.kill('SIGTERM');
  const result=await exited;
  assert.equal(result.status,0,'the fixture writer must exit normally through its cleanup handler');
  assert.equal(result.signal,null,'the fixture writer must not be killed before installing cleanup');
  assert.equal(existsSync(f.lock),false,'child cleanup must release the lease before the parent takes it');
  assert.equal(existsSync(f.lease),false);
  const store=new EventStore(f.directory);store.close();
});
