import { accessSync, constants, mkdirSync, openSync, closeSync, readFileSync, writeFileSync, renameSync, unlinkSync, lstatSync, fsyncSync } from 'node:fs';
import { join, isAbsolute } from 'node:path';
import { randomUUID } from 'node:crypto';
import {openContinuity} from './delivery-continuity.mjs';
import { acquireWriterLease } from './writer-lease.mjs';

export const MAX_STATE_BYTES=8*1024*1024;

// One writer per state directory. writer.lock stays the externally consumed
// bare decimal PID. Exclusive ownership is established by the adjacent
// nonempty writer.lease claim (src/writer-lease.mjs): a proven-dead claim and a
// proven-dead legacy writer.lock are recovered automatically, while a live,
// unknown, malformed or unsafe one fails closed for operator review.
export class EventStore {
  constructor(directory, options = {}) {
    if (!isAbsolute(directory)) throw new Error('event state directory must be absolute');
    mkdirSync(directory, { recursive: true, mode: 0o700 });
    this.directory = directory;
    this.check(directory, true);
    this.path = join(directory, 'state.json');
    this.lock = join(directory, 'writer.lock');
    this.lease = acquireWriterLease(this.lock, options.lease);
    try {
      this.continuity=openContinuity(directory);
      try {
        this.check(this.path);
        if(lstatSync(this.path).size>MAX_STATE_BYTES)throw new Error('state_too_large');
        this.state = JSON.parse(readFileSync(this.path, 'utf8'));
        if (this.state.deliveryEpoch !== this.continuity?.epoch) throw Error('delivery_continuity_unproven');
        delete this.state.deliveryEpoch;
        if (this.state.schema !== 1 || !Array.isArray(this.state.subscriptions)) throw new Error('invalid event state');
      } catch (error) {
        if (this.continuity || error.code !== 'ENOENT') throw error;
        this.state = { schema: 1, subscriptions: [] };
      }
    } catch (error) { this.close(); throw error; }
  }
  check(path, directory = false) {
    const info = lstatSync(path);
    if (info.isSymbolicLink() || (directory ? !info.isDirectory() : !info.isFile()) ||
      (info.mode & 0o077) || (process.getuid && info.uid !== process.getuid())) throw new Error('unsafe event state permissions');
  }
  save({verifyUnchanged=false}={}) {
    this.lease.assertHeld();
    const encoded=JSON.stringify(this.continuity?{...this.state,deliveryEpoch:this.continuity.epoch}:this.state);
    if(Buffer.byteLength(encoded)>MAX_STATE_BYTES)throw new Error('state_too_large');
    if(verifyUnchanged && this.continuity){
      this.check(this.directory,true);
      accessSync(this.directory,constants.W_OK);
      if(this.continuity.matchesState(encoded)){
        this.lease.assertHeld();
        return;
      }
    }
    // A unique temp name means a temp abandoned by a killed writer can never
    // block a later commit. On failure only this attempt's temp is removed.
    const temp=this.path+'.'+randomUUID()+'.tmp';
    let created=false;
    try{
      const fd=openSync(temp,'wx',0o600);
      created=true;
      try{writeFileSync(fd,encoded);fsyncSync(fd);}finally{closeSync(fd);}
      this.lease.assertHeld();
      if(this.continuity)this.continuity.publish(this.path,temp,encoded);
      else renameSync(temp,this.path);
    }catch(error){
      if(created&&this.continuity?.pendingTemp!==temp)try{unlinkSync(temp);}catch{}
      throw error;
    }
    const dir = openSync(this.directory, 'r');
    try { fsyncSync(dir); } finally { closeSync(dir); }
  }
  close() { if (this.lease) { const lease = this.lease; this.lease = null; lease.release(); } }
}
