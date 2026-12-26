import test from 'node:test';
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {mkdtempSync,readFileSync,rmSync} from 'node:fs';
import {randomBytes} from 'node:crypto';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath,pathToFileURL} from 'node:url';
const root=fileURLToPath(new URL('../',import.meta.url));
const base='7ae4c29e1a1a8a1c58f7682fdd34ffe467d4b08c';
function scratch(t){
  const dir=mkdtempSync(join(tmpdir(),'fabricated-events-transition-'));
  t.after(()=>rmSync(dir,{recursive:true,force:true}));
  return dir;
}
test('upgrade and rollback preserve the progressed outbox, ACK and suppressed disposition',async t=>{
  const before=scratch(t),directory=scratch(t);
  const input=execFileSync('git',['archive',base,'src/events-mcp'],{cwd:root,maxBuffer:8*1024*1024});
  execFileSync('tar',['-xf','-','-C',before],{input});
  let time=Date.UTC(2026,8,1),rows=[],accept=false;
  const now=()=>time,sent=[];
  const params={name:'synthetic.record.changed',arguments:{scope_id:'42'},ttlMs:3600000,
    delivery:{mode:'webhook',url:'https://example.test',secret:'whsec_'+randomBytes(32).toString('base64')}};
  const source={id:'synthetic',recordType:'record',scopeKey:'scope_id',scopes:['42'],contract:'fabricated_v1',pollMs:60000,
    async authorize(){},async snapshot(scope,{subscriptions}){
      const id=subscriptions[0].id;
      return {complete:true,bySubscription:{[id]:rows},checkpoints:{[id]:{contract:'fabricated_v1',count:rows.length}}};
    }};
  const post=async(_url,_headers,body)=>{
    if(JSON.parse(body).type==='verification')return {ok:true,body};
    sent.push(body);
    return {ok:accept,status:accept?200:503};
  };
  const disk=()=>JSON.parse(readFileSync(join(directory,'state.json')));
  async function run(tree,work){
    const {EventStore,EventEngine,createCatalog,createDeliveredEvents,createDispositionModule}=
      await import(pathToFileURL(join(tree,'src/events-mcp/index.mjs')));
    const catalog=createCatalog([source]),receiptApi=createDeliveredEvents(catalog);
    const {DeliveredEvents,deliveryReceipt}=receiptApi;
    const {DispositionLedger,dispositionReceiptBinding}=createDispositionModule({catalog,receiptApi});
    const store=new EventStore(directory);
    try{
      const receipts=new DeliveredEvents(store,{now});
      const engine=new EventEngine({store,owner:'fixture',sources:[source],now,post,maxTtlMs:3600000,sessionMs:null,
        retainDelivery:(sub,event,at)=>receipts.retain(deliveryReceipt(sub,event,at))});
      receipts.reconcilePending(engine);
      const ledger=new DispositionLedger(engine,receipts,{now});
      await work({engine,receipts,ledger,binding:()=>dispositionReceiptBinding(receipts.entries[0])});
    }finally{store.close();}
  }
  await run(before,async({engine})=>{
    await engine.subscribe(params);await engine.tick();
    time+=60000;rows=[{id:'fixture-1',version:'a'.repeat(64)}];await engine.tick();
    assert.equal(disk().subscriptions[0].pending.length,1);
  });
  const beforeUpgrade=disk();
  await run(root,async({engine,receipts,ledger,binding})=>{
    assert.deepEqual(disk(),beforeUpgrade);
    accept=true;time+=60000;await engine.tick();
    assert.equal(sent.length,2);assert.equal(sent[0],sent[1]);
    assert.equal(receipts.entries.length,1);
    const args={receipt:binding(),operation_id:'op_'+'a'.repeat(32)};
    const {fence,claim_token}=ledger.claim({...args,intent:'classify'});
    ledger.complete({...args,fence,claim_token,disposition:{classification:'suppressed',reason:'policy_suppressed'}});
    rows.push({id:'fixture-2',version:'b'.repeat(64)});time+=60000;await engine.tick();
  });
  const progressed=disk();
  assert.equal(progressed.subscriptions[0].sequence,2);
  assert.equal(progressed.subscriptions[0].pending.length,0);
  await run(before,async({engine,receipts,ledger,binding})=>{
    assert.deepEqual(disk(),progressed);assert.equal(receipts.entries.length,2);
    assert.match(JSON.stringify(ledger.read({receipts:[binding()]})),/policy_suppressed/);
    time+=60000;await engine.tick();assert.equal(sent.length,3);
  });
});
import {request,fixture,perform} from '../regressions/events/retry-fixture.mjs';
import {SourceRetryControl,submitRetry,RETRY_JOURNAL} from '../src/events-mcp/source-retry.mjs';
test('rollback to the public baseline preserves progressed core state and retry receipts, then upgrade suppresses a duplicate',async t=>{
 const {h}=await fixture(t),r=request(h);await perform(h,r);const core=readFileSync(join(h.directory,'state.json')),receipt=readFileSync(join(h.directory,RETRY_JOURNAL));h.store.close();
 const before=scratch(t);
 const input=execFileSync('git',['archive',base,'src/events-mcp'],{cwd:root,maxBuffer:8*1024*1024});
 execFileSync('tar',['-xf','-','-C',before],{input});
 const {EventStore,EventEngine}=await import(pathToFileURL(join(before,'src/events-mcp/index.mjs')));
 const oldStore=new EventStore(h.directory),old=new EventEngine({store:oldStore,owner:'fixture-owner',sources:[h.source],now:h.now,maxTtlMs:7200000,sessionMs:7200000});
 assert.equal(old.status().storage,'available');assert.deepEqual(readFileSync(join(h.directory,'state.json')),core);assert.deepEqual(readFileSync(join(h.directory,RETRY_JOURNAL)),receipt);oldStore.close();
 h.restart();const c=new SourceRetryControl(h.engine);assert.equal(c.receipt(r.operation_id).state,'committed');assert.equal(submitRetry(h.directory,r,h.now()).duplicate,true);
});
