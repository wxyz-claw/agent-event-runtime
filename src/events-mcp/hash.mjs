import { createHash } from 'node:crypto';
import { readSync } from 'node:fs';
export const digest = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');

// Fingerprint every byte, including a short final block. Bound transient
// storage even when concurrently checking several large files.
export function fileDigest(fd,size){
 const block=Buffer.allocUnsafe(Math.min(size+1,65536)),hash=createHash('sha256');
 let total=0;
 for(;;){
  const n=readSync(fd,block,0,block.length,null);
  if(!n)break;
  total+=n;
  if(total>size)throw Error('file_size_changed');
  hash.update(n===block.length?block:block.subarray(0,n));
 }
 if(total!==size)throw Error('file_size_changed');
 return hash.digest('hex');
}
