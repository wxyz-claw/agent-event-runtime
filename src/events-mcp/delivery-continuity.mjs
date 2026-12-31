// A private installation opts in only at an exclusive, stopped release.
// The old engine rejects the extra state key before any delivery. The seal
// contains only digests, an epoch and at most one pending rename.
import {createHash,randomUUID} from 'node:crypto';
import {fileDigest} from './hash.mjs';
import {constants,fstatSync,closeSync,openSync,fsyncSync,lstatSync,readFileSync,renameSync,unlinkSync,writeFileSync} from 'node:fs';
import {join,basename} from 'node:path';
const hash=b=>createHash('sha256').update(b).digest('hex');
const checkpoint='delivery-continuity.json',state='state.json',catalog='delivered-events.json';
const requireProof=ok=>{if(!ok)throw Error('delivery_continuity_unproven');};
function read(dir,name,limit,digestOnly=false){
 const path=join(dir,name);
 let st;
 try{st=lstatSync(path);}catch(error){if(error.code==='ENOENT')return null;throw error;}
 requireProof(st.isFile()&&st.uid===process.getuid()&&!(st.mode&0o077)&&st.size<=limit);
 if(!digestOnly)return readFileSync(path);
 const fd=openSync(path,constants.O_RDONLY|constants.O_NOFOLLOW);
 try{
  const opened=fstatSync(fd);
  requireProof(opened.ino===st.ino&&opened.dev===st.dev&&opened.uid===st.uid&&opened.mode===st.mode);
  return fileDigest(fd,st.size);
 }finally{closeSync(fd);}
}
function digest(dir,name){
 return read(dir,name,8*1024*1024,true);
}
export const deliveryPair=dir=>({[state]:digest(dir,state),[catalog]:digest(dir,catalog)});
function put(dir,name,value,attempt={}){
 const encoded=JSON.stringify(value);
 const path=join(dir,name),tmp=path+'.'+randomUUID()+'.tmp',fd=openSync(tmp,'wx',0o600);
 try{
  try{writeFileSync(fd,encoded);fsyncSync(fd);}finally{closeSync(fd);}
  attempt.renaming=true;
  renameSync(tmp,path);
  const anchor=openSync(dir,'r');try{fsyncSync(anchor);}finally{closeSync(anchor);}
  return encoded;
 }catch(error){
  // A consumed or uninspectable checkpoint temp leaves rename uncertain.
  try{unlinkSync(tmp);attempt.renaming=false;}catch{}
  throw error;
 }
}
function check(dir,record,bytes){
 const {epoch,pair,write}=record;
 requireProof(typeof epoch==='string'&&/^[0-9a-f-]{36}$/.test(epoch)&&pair?.[state]);
 const observed=deliveryPair(dir);let interrupted=false;
 for(const name of [state,catalog]){
  if(pair[name]===observed[name])continue;
  // Before rename, the exact, private temp still exists. Once consumed, a
  // return to the previous digest is evidence loss, never a retry signal.
  requireProof(write?.name===name&&write.previous===observed[name]&&
   typeof write.temp==='string'&&basename(write.temp)===write.temp&&write.temp.startsWith(name+'.')&&
   write.temp.endsWith('.tmp')&&digest(dir,write.temp)===pair[name]);
  interrupted=true;
 }
 return {pair:observed,sealed:interrupted?put(dir,checkpoint,{epoch,pair:observed}):bytes.toString()};
}
export function openContinuity(dir){
 const bytes=read(dir,checkpoint,2048);
 if(!bytes)return null;
 const record=JSON.parse(bytes),epoch=record.epoch;
 let {pair,sealed}=check(dir,record,bytes);
 // While the intent may be durable, only this exact temp proves that
 // rename never occurred. Keep it through any failure retiring the intent.
 let pendingTemp=null;
 return{epoch,get pendingTemp(){return pendingTemp;},
 matchesState(encoded){
  // No timestamp cache. Both durable halves and their exact checkpoint
  // must still match this writer's last successful publication.
  requireProof(!pendingTemp&&read(dir,checkpoint,2048)?.equals(Buffer.from(sealed)));
  const observed=deliveryPair(dir);
  requireProof(observed[state]===pair[state]&&observed[catalog]===pair[catalog]);
  return hash(encoded)===pair[state];
 },
 publish(path,temp,encoded){
  const name=basename(path);
  requireProof(!pendingTemp&&(name===state||name===catalog)&&digest(dir,name)===pair[name]);
  const next=hash(encoded),write={name,previous:pair[name],temp:basename(temp)};
  const intent={epoch,pair:{...pair,[name]:next},write},attempt={};
  pendingTemp=temp;
  try{
   const updated=put(dir,checkpoint,intent,attempt);
   renameSync(temp,path);sealed=updated;pair[name]=next;pendingTemp=null;
  }catch(error){
   // If publication certainly did not occur, retire the intent before the
   // caller cleans its own temp. Otherwise require a fresh owner to reload.
   const sibling=name===state?catalog:state;
   if(digest(dir,write.temp)===next&&digest(dir,name)===pair[name]&&digest(dir,sibling)===pair[sibling]){
    const current=read(dir,checkpoint,2048);
    // No withdrawal is needed if the intent never landed. Never infer
    // durability from the visible pair after a failed directory fsync.
    if(!attempt.renaming&&current?.equals(Buffer.from(sealed)))pendingTemp=null;
    else if(current?.equals(Buffer.from(JSON.stringify(intent)))){
     sealed=put(dir,checkpoint,{epoch,pair});pendingTemp=null;
    }
   }
   throw error;
  }
 }};
}

// Caller holds the release interlock in writer.lease with the old owner gone.
export function sealDelivery(dir,expected){
 const pair=deliveryPair(dir),record=read(dir,checkpoint,2048);
 // A publisher may have stopped between sealing the digest and installing
 // the epoch, or between installing the epoch and removing the interlock.
 if(record){
  const {enrolling,epoch,pair:sealed}=JSON.parse(record);
  if(enrolling===expected[state]&&pair[catalog]===expected[catalog]&&sealed[catalog]===expected[catalog]){
   if(pair[state]===expected[state]){
    const data=JSON.parse(read(dir,state,8*1024*1024));
    data.deliveryEpoch=epoch;
    requireProof(hash(JSON.stringify(data))===sealed[state]);
    put(dir,state,data);
   }
   requireProof(openContinuity(dir)?.epoch===epoch);
   return;
  }
 }
 const previous=openContinuity(dir);
 requireProof(pair[state]&&pair[state]===expected[state]&&pair[catalog]===expected[catalog]);
 const bytes=read(dir,state,8*1024*1024),data=JSON.parse(bytes);
 requireProof(hash(bytes)===pair[state]&&data.schema===1&&Array.isArray(data.subscriptions)&&data.deliveryEpoch===previous?.epoch);
 if(previous)return;
 data.deliveryEpoch=randomUUID();
 const encoded=JSON.stringify(data);
 requireProof(Buffer.byteLength(encoded)<=8*1024*1024);
 put(dir,checkpoint,{epoch:data.deliveryEpoch,enrolling:pair[state],pair:{...pair,[state]:hash(encoded)}});
 put(dir,state,data);
 openContinuity(dir);
}


export function recordActivation(store,source){
 if(!store.continuity)return;
 store.lease.assertHeld();
 put(store.directory,'delivery-activation.json',{source,epoch:store.continuity.epoch,lease:store.lease.entryName});
 store.lease.assertHeld();
}
