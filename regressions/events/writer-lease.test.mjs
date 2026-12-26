// Fabricated fixtures only: temporary owner-only directories, synthetic bytes
// and fabricated child processes. No private state, browser, network or runtime.
// Run: node --test regressions/events/writer-lease.test.mjs.
//
// Focused coverage of the nonempty-directory writer.lease claim, including
// deterministic reentrant interleavings built from the internal hooks. Every
// step performs real filesystem operations; no timing sleeps are used to
// establish an ordering.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import {spawn} from 'node:child_process';
import {syncBuiltinESMExports} from 'node:module';
import {chmodSync,closeSync,existsSync,lstatSync,mkdirSync,mkdtempSync,openSync,readFileSync,readdirSync,rmSync,symlinkSync,unlinkSync,writeFileSync} from 'node:fs';
import {randomUUID} from 'node:crypto';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {acquireWriterLease,recoverWriterLock,writerLeasePath} from '../../src/events-mcp/writer-lease.mjs';

const DEAD=2147483647; // no such PID on this host
const aliveByPid=dead=>pid=>pid===dead?'dead':'live';
function fixture(t){
  const dir=mkdtempSync(join(tmpdir(),'synthetic-writer-lease-'));
  t.after(()=>rmSync(dir,{recursive:true,force:true}));
  const lock=join(dir,'writer.lock');
  return{dir,lock,lease:writerLeasePath(lock)};
}
function waitForText(child, text, timeoutMs=5000){
  if(child.exitCode!==null || child.signalCode!==null)return Promise.reject(new Error('synthetic_child_exited_before_ready'));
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
function cleanupChild(child){
  return new Promise(resolve=>{
    if(child.exitCode!==null || child.signalCode!==null)return resolve();
    const finish=()=>{clearTimeout(timer);child.off('close',finish);resolve();};
    const timer=setTimeout(()=>{try{child.kill('SIGKILL');}catch{}finish();},3000);
    child.once('close',finish);
    try{child.kill('SIGKILL');}catch{}
  });
}
function freshDir(){
  return mkdtempSync(join(tmpdir(),'synthetic-writer-lease-case-'));
}
function fabricateClaim(dir,pid,{name='owner-'+pid+'-'+randomUUID(),content=String(pid),mode=0o600,dirMode=0o700}={}){
  const lease=join(dir,'writer.lease');
  if(!existsSync(lease))mkdirSync(lease,{mode:dirMode});
  if(dirMode!==0o700)chmodSync(lease,dirMode);
  const path=join(lease,name);
  writeFileSync(path,content,{mode:0o600});
  if(mode!==0o600)chmodSync(path,mode);
  return{lease,path,name};
}
function rawLock(dir,content,mode=0o600){
  const lock=join(dir,'writer.lock');
  writeFileSync(lock,content,{mode:0o600});
  if(mode!==0o600)chmodSync(lock,mode);
  return lock;
}
const entries=lease=>readdirSync(lease);
const candidates=dir=>readdirSync(dir).filter(name=>name.startsWith('.writer-lease-candidate'));

test('absent lock publishes the bare PID and a single owner-only claim',t=>{
  const f=fixture(t);
  const handle=acquireWriterLease(f.lock);
  assert.equal(readFileSync(f.lock,'utf8'),String(process.pid));
  assert.equal(lstatSync(f.lock).mode&0o777,0o600);
  assert.equal(lstatSync(f.lease).mode&0o777,0o700);
  assert.deepEqual(entries(f.lease),[handle.entryName]);
  assert.match(handle.entryName,/^owner-[1-9][0-9]{0,9}-[0-9a-f-]{36}$/);
  handle.assertHeld();
  assert.throws(()=>acquireWriterLease(f.lock),{code:'EEXIST'});
  handle.release();
  assert.equal(existsSync(f.lock),false);
  assert.equal(existsSync(f.lease),false);
  assert.deepEqual(candidates(f.dir),[]);
});

test('a proven-dead claim entry is reclaimed and a live one is refused',t=>{
  const f=fixture(t);
  fabricateClaim(f.dir,DEAD);
  const handle=acquireWriterLease(f.lock,{isAlive:aliveByPid(DEAD)});
  handle.assertHeld();
  assert.equal(entries(f.lease)[0],handle.entryName);
  handle.release();
  fabricateClaim(f.dir,process.pid);
  assert.throws(()=>acquireWriterLease(f.lock,{isAlive:aliveByPid(DEAD)}),{code:'EEXIST'});
  assert.equal(entries(f.lease).length,1);
});

test('an empty leftover claim directory is removable and does not block',t=>{
  const f=fixture(t);
  mkdirSync(f.lease,{mode:0o700});
  const handle=acquireWriterLease(f.lock);
  handle.assertHeld();
  handle.release();
  assert.equal(existsSync(f.lease),false);
});

test('a reused live PID in a claim entry blocks without deletion',{timeout:10000},async t=>{
  const f=fixture(t);
  const child=spawn(process.execPath,['-e','process.stdout.write("ready\\n");setInterval(()=>{},1000)'],{env:{},stdio:['ignore','pipe','ignore']});
  t.after(()=>cleanupChild(child));
  await waitForText(child,'ready');
  const fabricated=fabricateClaim(f.dir,child.pid);
  assert.throws(()=>acquireWriterLease(f.lock),{code:'EEXIST'});
  assert.equal(entries(f.lease).length,1);
  assert.equal(readFileSync(fabricated.path,'utf8'),String(child.pid));
});

test('unknown liveness fails closed without deleting the claim',t=>{
  const f=fixture(t);
  const fabricated=fabricateClaim(f.dir,DEAD);
  assert.throws(()=>acquireWriterLease(f.lock,{isAlive:()=> 'unknown'}),/stale_writer_lock_operator_recovery_required/);
  assert.equal(readFileSync(fabricated.path,'utf8'),String(DEAD));
});

test('malformed, multi-entry and unsafe claims fail closed untouched',()=>{
  const cases=[
    ['multiple entries',dir=>{fabricateClaim(dir,DEAD);writeFileSync(join(dir,'writer.lease','synthetic-extra'),'1',{mode:0o600});},/writer_lease_malformed/],
    ['unexpected entry name',dir=>{fabricateClaim(dir,DEAD,{name:'synthetic-owner-name'});},/writer_lease_malformed/],
    ['content does not match name',dir=>{fabricateClaim(dir,DEAD,{content:'999'});},/writer_lease_malformed/],
    ['non-private entry',dir=>{fabricateClaim(dir,DEAD,{mode:0o644});},/unsafe_writer_lock/],
    ['non-private directory',dir=>{fabricateClaim(dir,DEAD,{dirMode:0o755});},/unsafe_writer_lock/]
  ];
  for(const [label,prepare,expected] of cases){
    const dir=freshDir();
    try{
      prepare(dir);
      assert.throws(()=>acquireWriterLease(join(dir,'writer.lock'),{isAlive:aliveByPid(DEAD)}),expected,label);
      assert.equal(existsSync(join(dir,'writer.lease')),true,label);
    }finally{rmSync(dir,{recursive:true,force:true});}
  }
  const dir=freshDir();
  try{
    writeFileSync(join(dir,'synthetic-target'),String(DEAD),{mode:0o600});
    symlinkSync(join(dir,'synthetic-target'),join(dir,'writer.lease'));
    assert.throws(()=>acquireWriterLease(join(dir,'writer.lock')),/unsafe_writer_lock/);
    assert.equal(lstatSync(join(dir,'writer.lease')).isSymbolicLink(),true);
  }finally{rmSync(dir,{recursive:true,force:true});}
});

test('legacy writer.lock classification recovers dead and refuses live, unknown, malformed and unsafe',()=>{
  const dir=freshDir();
  try{
    const lock=rawLock(dir,String(DEAD));
    const handle=acquireWriterLease(lock);
    handle.assertHeld();
    assert.equal(readFileSync(lock,'utf8'),String(process.pid));
    handle.release();
  }finally{rmSync(dir,{recursive:true,force:true});}
  for(const [label,prepare,isAlive,expected] of [
    ['live',dir=>rawLock(dir,String(process.pid)),undefined,{code:'EEXIST'}],
    ['unknown',dir=>rawLock(dir,String(DEAD)),()=> 'unknown',/writer_lock_owner_unverifiable/],
    ['empty',dir=>rawLock(dir,''),undefined,/stale_writer_lock_operator_recovery_required/],
    ['non-numeric',dir=>rawLock(dir,'synthetic'),undefined,/stale_writer_lock_operator_recovery_required/],
    ['world-readable',dir=>rawLock(dir,String(DEAD),0o644),undefined,/stale_writer_lock_operator_recovery_required/]
  ]){
    const caseDir=freshDir();
    try{
      prepare(caseDir);
      assert.throws(()=>acquireWriterLease(join(caseDir,'writer.lock'),isAlive?{isAlive}:undefined),expected,label);
      assert.equal(existsSync(join(caseDir,'writer.lease')),false,label);
      assert.deepEqual(candidates(caseDir),[],label);
    }finally{rmSync(caseDir,{recursive:true,force:true});}
  }
});

test('interleaved reclaimer A cannot displace live reclaimer B and C also loses',t=>{
  const f=fixture(t);
  fabricateClaim(f.dir,DEAD);
  let b=null,c=null;
  const hooks={observedStale(){
    b=acquireWriterLease(f.lock,{isAlive:aliveByPid(DEAD)});
    assert.throws(()=>{c=acquireWriterLease(f.lock,{isAlive:aliveByPid(DEAD)});},{code:'EEXIST'});
  }};
  assert.throws(()=>acquireWriterLease(f.lock,{isAlive:aliveByPid(DEAD),hooks}),{code:'EEXIST'});
  assert.equal(c,null);
  assert.ok(b,'B must publish a live claim');
  b.assertHeld();
  assert.deepEqual(entries(f.lease),[b.entryName],'exactly B remains the sole writer');
  assert.equal(readFileSync(f.lock,'utf8'),String(process.pid));
  assert.deepEqual(candidates(f.dir),[]);
  b.release();
  assert.equal(existsSync(f.lease),false);
});

test('a reclaimer paused after removing the stale entry cannot delete a newer claim',t=>{
  const f=fixture(t);
  fabricateClaim(f.dir,DEAD);
  let b=null;
  const hooks={afterReclaimEntry(){b=acquireWriterLease(f.lock,{isAlive:aliveByPid(DEAD)});}};
  assert.throws(()=>acquireWriterLease(f.lock,{isAlive:aliveByPid(DEAD),hooks}),{code:'EEXIST'});
  assert.ok(b);
  b.assertHeld();
  assert.deepEqual(entries(f.lease),[b.entryName]);
  b.release();
  assert.equal(existsSync(f.lease),false);
});

test('a release cannot remove a claim published during its final rmdir',t=>{
  const f=fixture(t);
  let a=null;
  const b=acquireWriterLease(f.lock,{isAlive:aliveByPid(DEAD),hooks:{beforeReleaseRmdir(){a=acquireWriterLease(f.lock,{isAlive:aliveByPid(DEAD)});}}});
  b.assertHeld();
  b.release();
  assert.ok(a,'A must take over the emptied claim');
  a.assertHeld();
  assert.deepEqual(entries(f.lease),[a.entryName],'B must not remove A\'s new claim');
  assert.equal(readFileSync(f.lock,'utf8'),String(process.pid));
  a.release();
  assert.equal(existsSync(f.lease),false);
});

test('a legacy writer that wins the bare-lock gap is preserved and the contender yields',t=>{
  const f=fixture(t);
  rawLock(f.dir,String(DEAD));
  const hooks={afterLegacyUnlink({lockPath}){
    const fd=openSync(lockPath,'wx',0o600);
    try{writeFileSync(fd,String(process.pid));}finally{closeSync(fd);}
  }};
  assert.throws(()=>acquireWriterLease(f.lock,{isAlive:aliveByPid(DEAD),hooks}),{code:'EEXIST'});
  assert.equal(readFileSync(f.lock,'utf8'),String(process.pid),'the legacy winner file must be preserved');
  assert.equal(existsSync(f.lease),false,'the yielding contender must release its claim');
  assert.deepEqual(candidates(f.dir),[]);
  unlinkSync(f.lock);
});

test('supervisor recovery releases a dead raw lock and refuses live, malformed and unsafe',t=>{
  const f=fixture(t);
  const dead=rawLock(f.dir,String(DEAD));
  assert.equal(recoverWriterLock(dead),'recovered');
  assert.equal(existsSync(dead),false);
  assert.equal(existsSync(f.lease),false);
  assert.equal(recoverWriterLock(f.lock),'absent');
  assert.equal(existsSync(f.lease),false);
  const live=rawLock(f.dir,String(process.pid));
  assert.throws(()=>recoverWriterLock(live),{code:'EEXIST'});
  assert.equal(existsSync(live),true);
  assert.equal(existsSync(f.lease),false);
  for(const content of ['','synthetic-not-a-pid']){
    const malformed=rawLock(f.dir,content);
    assert.throws(()=>recoverWriterLock(malformed),error=>Boolean(error.message));
    assert.equal(existsSync(malformed),true);
    unlinkSync(malformed);
  }
  const unsafe=rawLock(f.dir,String(DEAD),0o644);
  assert.throws(()=>recoverWriterLock(unsafe),error=>Boolean(error.message));
  assert.equal(existsSync(unsafe),true);
  unlinkSync(unsafe);
});

test('non-canonical and unsafe lock paths fail closed without touching unrelated files',()=>{
  const dir=freshDir();
  try{
    const record=join(dir,'operator-record');
    writeFileSync(record,String(DEAD),{mode:0o600});
    for(const target of ['operator-record',record]){
      assert.throws(()=>recoverWriterLock(target),/non_canonical_writer_lock_path/);
      assert.throws(()=>acquireWriterLease(target),/non_canonical_writer_lock_path/);
      assert.equal(readFileSync(record,'utf8'),String(DEAD));
      assert.equal(existsSync(join(dir,'writer.lease')),false);
      assert.equal(existsSync(join(dir,'writer.lock')),false);
    }
    assert.equal(recoverWriterLock(join(dir,'missing','writer.lock')),'absent');
    assert.throws(()=>acquireWriterLease(join(dir,'missing','writer.lock')),/writer_lease_directory_missing/);
    const open=join(dir,'open');
    mkdirSync(open,{mode:0o700});chmodSync(open,0o755);
    assert.throws(()=>recoverWriterLock(join(open,'writer.lock')),/unsafe_writer_lock/);
    assert.throws(()=>acquireWriterLease(join(open,'writer.lock')),/unsafe_writer_lock/);
    assert.deepEqual(readdirSync(open),[]);
  }finally{rmSync(dir,{recursive:true,force:true});}
});

test('a symlink/.. alias lock path is rejected before any claim mutation',()=>{
  const dir=freshDir();
  try{
    const anchor=join(dir,'anchor'),actual=join(dir,'actual');
    mkdirSync(anchor,{mode:0o700});mkdirSync(actual,{mode:0o700});mkdirSync(join(actual,'sub'),{mode:0o700});
    symlinkSync(join(actual,'sub'),join(anchor,'link'));
    const normal=join(actual,'writer.lock');writeFileSync(normal,String(DEAD),{mode:0o600});
    const alias=anchor+'/link/../writer.lock';
    assert.throws(()=>acquireWriterLease(alias),/non_canonical_writer_lock_path/);
    assert.throws(()=>recoverWriterLock(alias),/non_canonical_writer_lock_path/);
    assert.equal(readFileSync(normal,'utf8'),String(DEAD),'the raw lock must be preserved');
    assert.equal(existsSync(join(actual,'writer.lease')),false);
    assert.equal(existsSync(join(anchor,'writer.lease')),false);
    assert.deepEqual(readdirSync(actual).sort(),['sub','writer.lock']);
    assert.deepEqual(readdirSync(anchor),['link']);
    assert.deepEqual(candidates(dir),[]);
  }finally{rmSync(dir,{recursive:true,force:true});}
});

test('an unsafe empty claim directory is preserved, never overwritten',t=>{
  const f=fixture(t);
  mkdirSync(f.lease,{mode:0o700});chmodSync(f.lease,0o755);
  const before=lstatSync(f.lease);
  assert.throws(()=>acquireWriterLease(f.lock),/unsafe_writer_lock/);
  assert.throws(()=>recoverWriterLock(f.lock),/unsafe_writer_lock/);
  const after=lstatSync(f.lease);
  assert.equal(after.isDirectory(),true);
  assert.equal(after.mode&0o777,0o755);
  assert.equal(after.ino,before.ino,'the original unsafe inode must be preserved');
  assert.deepEqual(readdirSync(f.lease),[]);
  assert.equal(existsSync(f.lock),false);
  assert.deepEqual(candidates(f.dir),[]);
});

test('a candidate open collision is never removed',t=>{
  const f=fixture(t);
  const original=fs.openSync;let collision=null;
  fs.openSync=(path,flags,mode)=>{
    if(flags==='wx' && String(path).includes('.writer-lease-candidate-') && !collision){
      fs.openSync=original;syncBuiltinESMExports();
      collision=path;writeFileSync(path,'synthetic collision',{mode:0o600});
      throw Object.assign(new Error('synthetic exclusive-open collision'),{code:'EEXIST'});
    }
    return original(path,flags,mode);
  };
  syncBuiltinESMExports();
  try{
    assert.throws(()=>acquireWriterLease(f.lock),{code:'EEXIST'});
    assert.ok(collision);
    assert.equal(readFileSync(collision,'utf8'),'synthetic collision','a file the contender did not create must survive');
  }finally{
    fs.openSync=original;syncBuiltinESMExports();
  }
});

for(const [label,install] of [
  ['write',original=>{let fired=false;return{patched:(target,...rest)=>{if(typeof target==='number' && !fired){fired=true;throw Object.assign(new Error('synthetic write failure'),{code:'ENOSPC'});}return original(target,...rest);},restore:()=>{}};}],
  ['fsync',original=>{let fired=false;return{patched:fd=>{if(!fired){fired=true;throw Object.assign(new Error('synthetic fsync failure'),{code:'EIO'});}return original(fd);},restore:()=>{}};}]
]){
  test(`a candidate ${label} failure removes only its own unpublished candidate`,t=>{
    const f=fixture(t);
    const original=fs[label==='write'?'writeFileSync':'fsyncSync'];
    const {patched}=install(original);
    fs[label==='write'?'writeFileSync':'fsyncSync']=patched;
    syncBuiltinESMExports();
    try{
      assert.throws(()=>acquireWriterLease(f.lock),error=>Boolean(error.code));
    }finally{
      fs[label==='write'?'writeFileSync':'fsyncSync']=original;syncBuiltinESMExports();
    }
    assert.deepEqual(candidates(f.dir),[]);
    assert.equal(existsSync(f.lock),false);
    assert.equal(existsSync(f.lease),false);
  });
}
