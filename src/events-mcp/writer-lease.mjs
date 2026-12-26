// Internal single-writer lease for Events durable state.
//
// The externally readable writer.lock stays a bare decimal PID. Mutual
// exclusion is established separately by an owner-only nonempty claim
// directory adjacent to writer.lock (default `writer.lease`). The exclusion
// primitive is that POSIX rename cannot replace a nonempty directory, so at
// most one contender can publish a claim. A published claim is only ever
// removed by deleting the exact unique `owner-<pid>-<uuid>` entry it contains
// and then rmdir-ing the now-empty directory; a concurrent contender that
// publishes a new nonempty claim is therefore never displaced or deleted.
// This file is Node standard library only and has no environment/request
// switches; the optional `hooks`/`isAlive` seams exist only for deterministic
// tests.
import {closeSync,constants,fsyncSync,fstatSync,linkSync,lstatSync,mkdirSync,openSync,readFileSync,readdirSync,renameSync,rmdirSync,unlinkSync,writeFileSync} from 'node:fs';
import {randomUUID} from 'node:crypto';
import {basename,dirname,isAbsolute,join,resolve} from 'node:path';

const ENTRY=/^owner-([1-9][0-9]{0,9})-([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$/;
const PID=/^[1-9][0-9]{0,9}$/;
const MAX_LOCK_BYTES=64,LOCK_ATTEMPTS=4;
const busy=message=>{const error=new Error(message);error.code='EEXIST';return error;};
const fail=message=>new Error(message);
const unsafe=()=>Object.assign(new Error('unsafe_writer_lock'),{code:'UNSAFE_WRITER_LOCK'});
const pidOf=value=>{const pid=Number(value);return Number.isSafeInteger(pid)&&pid>0&&pid<=0x7fffffff?pid:null;};

export function writerLeasePath(lockPath){
  return join(dirname(lockPath),'writer.lease');
}
// Automatic recovery may only ever touch the canonical Events writer lock.
// Anything else (relative, lexically non-normalized like a symlink/.. alias,
// wrong basename, unsafe/missing directory) must leave unrelated files and
// directory contents untouched and fail closed. The lexical-normalization
// check matters because the OS resolves a raw writer.lock through symlinks/..
// while path.join would normalize the adjacent writer.lease differently.
function requireCanonicalLockPath(lockPath){
  if(!isAbsolute(lockPath) || basename(lockPath)!=='writer.lock' || resolve(lockPath)!==lockPath)throw fail('non_canonical_writer_lock_path');
}
function requirePrivateDirectory(path){
  let info;
  try{info=lstatSync(path);}catch(error){if(error.code==='ENOENT')return false;throw error;}
  if(info.isSymbolicLink() || !info.isDirectory() || (info.mode&0o077) ||
     (process.getuid && info.uid!==process.getuid()))throw unsafe();
  return true;
}
function fsyncDir(path){
  const fd=openSync(path,'r');
  try{fsyncSync(fd);}finally{closeSync(fd);}
}
function readRaw(path,maxBytes){
  let info;
  try{info=lstatSync(path);}catch(error){if(error.code==='ENOENT')return null;throw error;}
  if(info.isSymbolicLink() || !info.isFile() || (info.mode&0o077) ||
     (process.getuid && info.uid!==process.getuid()) || info.size>maxBytes)throw unsafe();
  let fd;
  try{fd=openSync(path,constants.O_RDONLY|(constants.O_NOFOLLOW??0));}
  catch(error){
    if(error.code==='ENOENT')return null;
    if(error.code==='ELOOP')throw unsafe();
    throw error;
  }
  try{
    const opened=fstatSync(fd);
    if(!opened.isFile() || opened.ino!==info.ino || opened.dev!==info.dev || (opened.mode&0o077) ||
       opened.size>maxBytes || (process.getuid && opened.uid!==process.getuid()))throw unsafe();
    return{raw:readFileSync(fd,'utf8'),ino:info.ino,dev:info.dev};
  }finally{closeSync(fd);}
}
function leaseDirInfo(path){
  let info;
  try{info=lstatSync(path);}catch(error){if(error.code==='ENOENT')return null;throw error;}
  if(info.isSymbolicLink() || !info.isDirectory() || (info.mode&0o077) ||
     (process.getuid && info.uid!==process.getuid()))throw unsafe();
  return{ino:info.ino,dev:info.dev};
}
// A concurrent reclaimer can remove the whole claim directory between a
// successful lstat and this listing; that is "already gone", not an error.
function entriesOf(path){
  try{return readdirSync(path);}catch(error){if(error.code==='ENOENT')return null;throw error;}
}
function removeOwn(path,ino,dev){
  try{
    const info=lstatSync(path);
    if(info.isFile() && info.ino===ino && info.dev===dev)unlinkSync(path);
  }catch{}
}
function cleanupCandidate(candidate){
  removeOwn(candidate.entryPath,candidate.entryIno,candidate.entryDev);
  try{rmdirSync(candidate.dir);}catch{}
}
function prepareCandidate(parent){
  const dir=join(parent,'.writer-lease-candidate-'+randomUUID()),entryName='owner-'+process.pid+'-'+randomUUID(),entryPath=join(dir,entryName);
  mkdirSync(dir,{mode:0o700});
  let created=false,stat=null;
  try{
    const fd=openSync(entryPath,'wx',0o600);
    created=true;
    try{writeFileSync(fd,String(process.pid));fsyncSync(fd);}finally{closeSync(fd);}
    stat=lstatSync(entryPath);
    if(!stat.isFile())throw unsafe();
    fsyncDir(dir);
  }catch(error){
    // Remove only this attempt's created, still-unpublished entry. An open
    // collision (created=false) is never unlinked; a nonempty candidate dir is
    // simply left in place rather than deleting a file we did not create.
    if(created)try{unlinkSync(entryPath);}catch{}
    try{rmdirSync(dir);}catch{}
    throw error;
  }
  return{dir,entryName,entryPath,entryIno:stat.ino,entryDev:stat.dev};
}
const defaultAlive=pid=>{try{process.kill(pid,0);return 'live';}catch(error){return error.code==='ESRCH'?'dead':'unknown';}};
const liveness=(pid,isAlive)=>(isAlive??defaultAlive)(pid);

// Remove an abandoned claim only through its exact unique dead entry. A live,
// unknown, malformed or unsafe claim fails closed; a newer nonempty claim can
// never be matched by the old unique name and cannot be removed by rmdir.
function reclaimStale(leasePath,{isAlive,hooks={}}={}){
  const dirInfo=leaseDirInfo(leasePath);
  if(!dirInfo)return 'retry';
  const names=entriesOf(leasePath);
  if(names===null)return 'retry';
  if(!names.length){try{rmdirSync(leasePath);}catch(error){if(!['ENOTEMPTY','EEXIST','ENOENT'].includes(error.code))throw error;}return 'retry';}
  if(names.length!==1)throw fail('writer_lease_malformed');
  const match=ENTRY.exec(names[0]);
  if(!match)throw fail('writer_lease_malformed');
  const entryPath=join(leasePath,names[0]);
  const entry=readRaw(entryPath,MAX_LOCK_BYTES);
  if(!entry)return 'retry';
  const pid=pidOf(match[1]);
  if(!pid || entry.raw!==String(pid))throw fail('writer_lease_malformed');
  hooks.observedStale?.({leasePath,entryPath,pid});
  const state=liveness(pid,isAlive);
  if(state==='live')throw busy('writer_lock_held_by_live_owner');
  if(state!=='dead')throw fail('stale_writer_lock_operator_recovery_required');
  const dirNow=leaseDirInfo(leasePath);
  if(!dirNow || dirNow.ino!==dirInfo.ino || dirNow.dev!==dirInfo.dev)return 'retry';
  const entryNow=readRaw(entryPath,MAX_LOCK_BYTES);
  if(!entryNow || entryNow.ino!==entry.ino || entryNow.dev!==entry.dev || entryNow.raw!==entry.raw)return 'retry';
  // A concurrent reclaimer may have removed the same unique stale entry first;
  // ENOENT means it is already reclaimed, never a live claim.
  try{unlinkSync(entryPath);}catch(error){if(error.code==='ENOENT')return 'retry';throw error;}
  hooks.afterReclaimEntry?.({leasePath,entryPath,pid});
  try{rmdirSync(leasePath);}catch(error){if(!['ENOTEMPTY','EEXIST','ENOENT'].includes(error.code))throw error;}
  return 'retry';
}
// Validate an existing claim destination before replacing an empty one: an
// unsafe or foreign inode must never be renamed over. A safe empty directory is
// removed only after an inode re-check, so a concurrently published nonempty
// safe claim makes rmdir fail and is preserved.
function settleClaimSlot(leasePath){
  const info=leaseDirInfo(leasePath);
  if(!info)return 'absent';
  const names=entriesOf(leasePath);
  if(names===null)return 'retry';
  if(names.length)return 'nonempty';
  const now=leaseDirInfo(leasePath);
  if(!now || now.ino!==info.ino || now.dev!==info.dev)return 'retry';
  const again=entriesOf(leasePath);
  if(again===null)return 'retry';
  if(again.length)return 'nonempty';
  try{rmdirSync(leasePath);}catch(error){if(!['ENOTEMPTY','EEXIST','ENOENT'].includes(error.code))throw error;return 'retry';}
  return 'absent';
}
function claimOwnership(lockPath,{isAlive,hooks={}}={}){
  requireCanonicalLockPath(lockPath);
  const leasePath=writerLeasePath(lockPath),parent=dirname(leasePath);
  if(!requirePrivateDirectory(parent))throw fail('writer_lease_directory_missing');
  for(let attempt=0;attempt<LOCK_ATTEMPTS;attempt++){
    const slot=settleClaimSlot(leasePath);
    if(slot==='nonempty'){reclaimStale(leasePath,{isAlive,hooks});continue;}
    if(slot==='retry')continue;
    const prepared=prepareCandidate(parent);
    let renamed=false;
    try{
      try{renameSync(prepared.dir,leasePath);renamed=true;}
      catch(error){
        if(error.code==='ENOTEMPTY' || error.code==='EEXIST' || error.code==='ENOTDIR'){reclaimStale(leasePath,{isAlive,hooks});continue;}
        if(error.code==='ENOENT')throw fail('writer_lease_directory_missing');
        throw error;
      }
      const dir=leaseDirInfo(leasePath);
      return{lockPath,leasePath,entryName:prepared.entryName,entryPath:join(leasePath,prepared.entryName),entryIno:prepared.entryIno,entryDev:prepared.entryDev,leaseDirIno:dir.ino,leaseDirDev:dir.dev};
    }finally{
      if(!renamed)cleanupCandidate(prepared);
    }
  }
  throw busy('writer_lock_recovery_conflict');
}
function releaseClaim(claim,{hooks={}}={}){
  removeOwn(claim.lockPath,claim.entryIno,claim.entryDev);
  removeOwn(claim.entryPath,claim.entryIno,claim.entryDev);
  hooks.beforeReleaseRmdir?.({leasePath:claim.leasePath});
  try{rmdirSync(claim.leasePath);}catch(error){if(!['ENOTEMPTY','EEXIST','ENOENT'].includes(error.code))throw error;}
}
function assertHeld(claim){
  const dir=leaseDirInfo(claim.leasePath);
  if(!dir || dir.ino!==claim.leaseDirIno || dir.dev!==claim.leaseDirDev)throw fail('writer_lease_lost');
  const names=entriesOf(claim.leasePath);
  if(!names || names.length!==1 || names[0]!==claim.entryName)throw fail('writer_lease_lost');
  const entry=readRaw(claim.entryPath,MAX_LOCK_BYTES);
  if(!entry || entry.raw!==String(process.pid) || entry.ino!==claim.entryIno || entry.dev!==claim.entryDev)throw fail('writer_lease_lost');
  const lock=readRaw(claim.lockPath,MAX_LOCK_BYTES);
  if(!lock || lock.raw!==String(process.pid) || lock.ino!==claim.entryIno || lock.dev!==claim.entryDev)throw fail('writer_lease_lost');
}
function readLegacyLock(lockPath){
  let lock;
  try{lock=readRaw(lockPath,MAX_LOCK_BYTES);}
  catch(error){if(error.code==='UNSAFE_WRITER_LOCK')return{unsafe:true};throw error;}
  return{lock};
}
// Only the claim holder may reconcile writer.lock. A proven-dead regular
// private bare-PID lock is unlinked under the claim; the new bare PID is
// published with an exclusive hard link so a legacy writer that wins the gap
// is preserved and the contender reports busy.
function publishRawPid(claim,{isAlive,hooks={}}={}){
  const {lockPath,entryPath}=claim;
  const {lock,unsafe:unsafeLock}=readLegacyLock(lockPath);
  if(unsafeLock)throw fail('stale_writer_lock_operator_recovery_required');
  if(lock){
    const pid=PID.test(lock.raw)?pidOf(lock.raw):null;
    if(!pid)throw fail('stale_writer_lock_operator_recovery_required');
    const state=liveness(pid,isAlive);
    if(state==='live')throw busy('writer_lock_held_by_live_owner');
    if(state!=='dead')throw fail('writer_lock_owner_unverifiable');
    const now=readRaw(lockPath,MAX_LOCK_BYTES);
    if(!now || now.raw!==lock.raw || now.ino!==lock.ino || now.dev!==lock.dev)throw busy('writer_lock_changed');
    try{unlinkSync(lockPath);}catch(error){if(error.code!=='ENOENT')throw error;}
    hooks.afterLegacyUnlink?.({lockPath,pid});
  }
  try{linkSync(entryPath,lockPath);}
  catch(error){
    if(error.code==='EEXIST')throw busy('writer_lock_held_by_live_owner');
    if(error.code==='ENOENT')throw fail('writer_lease_lost');
    throw error;
  }
  fsyncDir(dirname(lockPath));
}
export function acquireWriterLease(lockPath,{isAlive,hooks={}}={}){
  const claim=claimOwnership(lockPath,{isAlive,hooks});
  try{
    publishRawPid(claim,{isAlive,hooks});
    const {lockPath:path,leasePath,entryName}=claim;
    let released=false;
    return{
      lockPath:path,leasePath,entryName,
      assertHeld(){if(released)throw fail('writer_lease_released');assertHeld(claim);},
      release(){if(released)return;released=true;releaseClaim(claim,{hooks});}
    };
  }catch(error){
    releaseClaim(claim);
    throw error;
  }
}
// Supervisor preflight: recover a proven-dead safe writer.lock under a bounded
// temporary claim, then release it so the real child can acquire normally.
export function recoverWriterLock(lockPath,{isAlive,hooks={}}={}){
  requireCanonicalLockPath(lockPath);
  const parent=dirname(lockPath);
  if(!requirePrivateDirectory(parent))return 'absent';
  const claim=claimOwnership(lockPath,{isAlive,hooks});
  try{
    const {lock,unsafe:unsafeLock}=readLegacyLock(lockPath);
    if(unsafeLock)throw fail('stale_writer_lock_operator_recovery_required');
    if(!lock)return 'absent';
    const pid=PID.test(lock.raw)?pidOf(lock.raw):null;
    if(!pid)throw fail('stale_writer_lock_operator_recovery_required');
    const state=liveness(pid,isAlive);
    if(state==='live')throw busy('writer_lock_held_by_live_owner');
    if(state!=='dead')throw fail('writer_lock_owner_unverifiable');
    const now=readRaw(lockPath,MAX_LOCK_BYTES);
    if(!now || now.raw!==lock.raw || now.ino!==lock.ino || now.dev!==lock.dev)throw busy('writer_lock_changed');
    try{unlinkSync(lockPath);}catch(error){if(error.code!=='ENOENT')throw error;}
    hooks.afterLegacyUnlink?.({lockPath,pid});
    return 'recovered';
  }finally{
    releaseClaim(claim);
  }
}
