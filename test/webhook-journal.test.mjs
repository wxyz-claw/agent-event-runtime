import assert from 'node:assert/strict';
import { createHmac, randomBytes } from 'node:crypto';
import { copyFileSync, mkdtempSync, rmSync } from 'node:fs';
import { request } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { SubscriptionRuntime, SubscriptionStore, digest, openWebhookJournal, webhookJournalGenesis } from 'agent-event-runtime';

// The witness is a test oracle outside the database snapshot. It models one
// exclusive owner, a verified consumer pair and synchronous, durable CAS.
async function fixture(t,{capacity=2,delivery=false}={}) {
  const directory=mkdtempSync(join(tmpdir(),'journal-'));
  const path=join(directory,'store'),sourceId='fixture',consumerId='worker',keyId='generated',key=randomBytes(32);
  const store=new SubscriptionStore(path);
  const runtime=new SubscriptionRuntime({store,sources:new Map([[sourceId,null]]),routes:new Map([[consumerId,{}]])});
  const {subscription_id:subscriptionId}=await runtime.createConfigured({
    version:1,mode:'emitted',source_id:sourceId,consumer_id:consumerId,delivery:{enabled:delivery},
  },'one');
  store.close();
  const fixed={sourceId,consumerId,subscriptionId,keyId,key,capacity,binding:digest(['sample','scope','owner','epoch','recipient'])};
  const h={path,directory,fixed,time:1700000000000};
  h.ticket={binding:fixed.binding,fence:digest('writer-1'),consumer:digest('consumer-0'),revision:0,
    head:webhookJournalGenesis(fixed),pending:null};
  h.live={binding:fixed.binding,fence:h.ticket.fence,consumer:h.ticket.consumer};
  const witness={
    read(){return h.denied?null:structuredClone(h.ticket);},
    compareAndSet(expected,next){
      assert.deepEqual(expected,h.ticket);
      const action=next.pending?'prepare':'finish';
      if (h.interrupt===action) throw Error('simulated unavailable witness');
      h.ticket=structuredClone(next);
      if (h.interrupt==='after-'+action) throw Error('simulated lost result');
      return true;
    },
  };
  h.create=(enroll=false,changes={})=>openWebhookJournal({
    path,...fixed,now:()=>h.time,witness,authorize:()=>h.live,enroll,...changes,
  });
  h.open=async (enroll=false,changes={})=>{
    h.journal=h.create(enroll,changes);
    h.port=await h.journal.listen();
  };
  h.close=async ()=>{await h.journal?.close();h.journal=null;};
  t.after(async()=>{await h.close();rmSync(directory,{recursive:true,force:true});});
  h.send=(id,body=id)=>{
    const stamp=String(h.time);
    const sig=createHmac('sha256',key).update(['agent-event-source-v1',sourceId,subscriptionId,keyId,id,stamp,''].join('\n')).update(body).digest('hex');
    return new Promise((resolve,reject)=>{
      const req=request({host:'127.0.0.1',port:h.port,method:'POST',path:'/events',agent:false,
        signal:AbortSignal.timeout(5000),headers:{'content-length':Buffer.byteLength(body),'x-event-id':id,
          'x-event-key-id':keyId,'x-event-timestamp':stamp,'x-event-signature':sig}}, res=>{
        res.on('error',reject).on('end',()=>resolve(res.statusCode)).resume();
      });
      req.on('error',reject).end(body);
    });
  };
  return h;
}

test('fixed enrollment binds capacity, principal and key across restart, even for duplicate ACKs',async t=>{
  const h=await fixture(t);
  await assert.rejects(h.open());
  await h.open(true);
  assert.equal(await h.send('A'),202);
  const a=h.journal.history().events[0];
  assert.equal(h.ticket.head.sequence,1);assert.equal(h.ticket.pending,null);
  h.denied=true;
  assert.equal(await h.send('A'),503);
  assert.equal(await h.send('B'),503);
  assert.throws(()=>h.journal.history());
  h.denied=false;
  const original=h.ticket.binding;
  h.ticket.binding=digest('different-subject');assert.equal(await h.send('B'),503);h.ticket.binding=original;
  await h.close();
  assert.throws(()=>new SubscriptionStore(h.path),/store_error/);
  await assert.rejects(h.open(true));
  await assert.rejects(h.open(false,{capacity:3}));
  await assert.rejects(h.open(false,{key:randomBytes(32)}));
  await assert.rejects(h.open(false,{witness:null}));
  h.live.fence=h.ticket.fence=digest('writer-2');h.live.consumer=h.ticket.consumer=digest('consumer-1');
  await h.open();
  assert.equal(await h.send('A'),200);
  assert.equal(await h.send('A','conflict'),409);
  assert.equal(await h.send('B'),202);
  assert.equal(await h.send('C'),503);
  assert.equal(await h.send('A'),200);
  const page=h.journal.history({limit:1});
  assert.deepEqual(page.events,[a]);assert.equal(page.has_more,true);
  assert.equal(h.journal.history({after_sequence:1}).events.length,1);
  assert.throws(()=>h.journal.history({after_sequence:3}));
});

test('a restored prefix and equal-length fork are both held despite an unchanged consumer',async t=>{
  const h=await fixture(t);
  const a=join(h.directory,'A'),ab=join(h.directory,'AB');
  await h.open(true);assert.equal(await h.send('A'),202);await h.close();
  const old=structuredClone(h.ticket);copyFileSync(h.path,a);
  await h.open();assert.equal(await h.send('B'),202);await h.close();
  const approved=structuredClone(h.ticket);copyFileSync(h.path,ab);
  copyFileSync(a,h.path);await assert.rejects(h.open());
  // Fabricate the other branch with a separate test oracle.
  h.ticket=old;await h.open();assert.equal(await h.send('C'),202);await h.close();
  assert.equal(h.ticket.head.sequence,approved.head.sequence);
  assert.notEqual(h.ticket.head.digest,approved.head.digest);
  h.ticket=approved;await assert.rejects(h.open());
  copyFileSync(ab,h.path);await h.open();
  assert.equal(await h.send('B'),200);assert.equal(h.journal.history().events.length,2);
});

test('only an exact prepared transition can recover across either commit boundary',async t=>{
  for(const step of ['prepare','after-prepare','finish','after-finish']){
    const h=await fixture(t);
    await h.open(true);assert.equal(await h.send('A'),202);
    h.interrupt=step;
    assert.equal(await h.send('B'),503);
    if (h.ticket.pending)assert.throws(()=>h.journal.history());
    await h.close();h.interrupt=null;h.live.fence=h.ticket.fence=digest('new-owner');
    await h.open();
    const committed=step==='finish'||step==='after-finish';
    assert.equal(h.ticket.pending,null);
    assert.equal(h.journal.history().events.length,committed?2:1);
    assert.equal(await h.send('B'),committed?200:202);
    assert.equal(await h.send('A'),200);
    assert.deepEqual(h.journal.history().events.map(e=>e.sequence),[1,2]);
  }
});

test('no auto-enrollment, direct delivery, missing consumer proof or implicit compaction',async t=>{
  const normal=await fixture(t,{delivery:true});
  await assert.rejects(normal.open(true));
  const h=await fixture(t);
  const consumer=h.ticket.consumer;
  delete h.ticket.consumer;await assert.rejects(h.open(true));h.ticket.consumer=consumer;
  await h.open(true);assert.equal(await h.send('A'),202);await h.close();
  const db=new DatabaseSync(h.path);
  try{
    assert.throws(()=>db.exec('DELETE FROM events'));
    assert.throws(()=>db.exec('UPDATE watch_configs SET revision=revision+1'));
  }finally{db.close();}
  await h.open();
  assert.equal(await h.send('A'),200);
});

test('a matching pending suffix cannot replace a different committed prefix',async t=>{
  const h=await fixture(t);
  await h.open(true);assert.equal(await h.send('A'),202);
  h.interrupt='finish';assert.equal(await h.send('B'),503);await h.close();
  const a=h.ticket.head;
  h.ticket.head={sequence:1,digest:digest('different-prefix')};
  h.interrupt=null;await assert.rejects(h.open());
  h.ticket.head=a;await h.open();assert.equal(await h.send('B'),200);
});

test('immediate shutdown waits for an in-progress loopback bind and releases the writer',async t=>{
  const h=await fixture(t),journal=h.create(true);
  const ready=journal.listen(),closing=journal.close();
  assert.equal(journal.close(),closing);
  await assert.rejects(ready);await closing;
  await h.open();assert.equal(await h.send('A'),202);
});

test('live owner, principal and consumer state must agree before acknowledgement and projection',async t=>{
  const h=await fixture(t);
  await h.open(true);assert.equal(await h.send('A'),202);
  const {proof}=h.journal.history();
  h.journal.assertCurrent(proof);
  for(const field of ['binding','consumer','fence']){
    h.live[field]=digest('other');
    assert.throws(()=>h.journal.history());
    assert.throws(()=>h.journal.assertCurrent(proof));
    assert.equal(await h.send('A'),503);assert.equal(await h.send('B'),503);
    h.live[field]=h.ticket[field];
  }
  assert.equal(h.ticket.head.sequence,1);
  const oldTicket=structuredClone(h.ticket);
  h.live.consumer=h.ticket.consumer=digest('confirmed');
  h.ticket.revision++;
  assert.throws(()=>h.journal.assertCurrent(proof));
  const after=h.journal.history();
  h.journal.assertCurrent(after.proof);
  const current=h.ticket;
  h.ticket=oldTicket;h.live.consumer=oldTicket.consumer;
  assert.throws(()=>h.journal.history());
  h.ticket=current;h.live.consumer=current.consumer;
  assert.equal(await h.send('B'),202);
  assert.throws(()=>h.journal.assertCurrent(after.proof));
  h.live.fence=h.ticket.fence=digest('replaced-writer');
  assert.throws(()=>h.journal.history());
  assert.equal(await h.send('B'),503);
});

test('missing, asynchronous or uncommitted proofs cannot acknowledge input',async t=>{
  const h=await fixture(t);
  await assert.rejects(h.open(true,{authorize:undefined}));
  await assert.rejects(h.open(true,{authorize:async()=>h.live}));
  await assert.rejects(h.open(true,{witness:{read:async()=>h.ticket,compareAndSet:()=>true}}));
  await h.open(true,{witness:{read:()=>h.ticket,compareAndSet:()=>true}});
  assert.equal(await h.send('A'),503);
  assert.equal(h.journal.history().events.length,0);
});
