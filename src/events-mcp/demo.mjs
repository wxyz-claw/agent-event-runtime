// Offline example. All identifiers, data, signing material and transport are local fixtures.
import assert from 'node:assert/strict';
import {randomBytes} from 'node:crypto';
import {mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {
  EventEngine, EventStore, createCatalog, createDeliveredEvents, createDispositionModule,
  createProfile, dispatcher, observationSource, signature
} from './index.mjs';

const directory = mkdtempSync(join(tmpdir(), 'events-demo-'));
const secret = 'whsec_' + randomBytes(32).toString('base64');
const _meta = {'io.modelcontextprotocol/protocolVersion':'2026-07-28', 'io.modelcontextprotocol/clientCapabilities':{}};
let store, engine, build = 1;
try {
  const source = observationSource({
    id:'build', scopeKey:'project', scopes:['example'], pollMs:60000,
    contract:'observe_change',
    async authorize(scope) { assert.equal(scope,'example'); },
    async read() {
      return {version:1, contract:'observe_change', coverage:'complete',
        authority:'authoritative', value:{build}};
    }
  });
  const catalog = createCatalog([{id:source.id, recordType:source.recordType}]);
  const receiptApi = createDeliveredEvents(catalog);
  const {DispositionLedger, dispositionReceiptBinding} = createDispositionModule({catalog,receiptApi});
  const received = [];
  async function post(_url, headers, body) {
    assert.equal(headers['webhook-signature'], signature(secret,headers['webhook-id'],headers['webhook-timestamp'],body));
    const event = JSON.parse(body);
    if (event.type === 'verification') return {status:200,ok:true,body};
    received.push(event);
    return {status:202,ok:true};
  }
  function open() {
    store = new EventStore(directory);
    const receipts = new receiptApi.DeliveredEvents(store);
    engine = new EventEngine({
      store,owner:'demo',sources:[source],profile:createProfile(catalog),post,
      retainDelivery(sub,event,at) {
        try { receipts.retain(receiptApi.deliveryReceipt(sub,event,at)); }
        catch (error) {
          try { receipts.assertWritable(); } catch { engine.failStorage(); }
          throw error;
        }
      }
    });
    receipts.reconcilePending(engine);
    return {receipts,ledger:new DispositionLedger(engine,receipts)};
  }
  open();
  const dispatch = dispatcher(engine);
  const {events} = await dispatch('events/list',{_meta});
  assert.deepEqual(events.map(e=>e.name),['build.change.modified','build.change.changed']);
  await dispatch('events/subscribe',{_meta,name:'build.change.modified',arguments:{project:'example'},
    delivery:{mode:'webhook',url:'https://receiver.example.test',secret}});
  await engine.tick();
  assert.equal(received.length,0);
  engine.pause();
  store.close();
  build++;
  const {receipts,ledger} = open();
  assert.deepEqual(await engine.wakeSource('build','example'),{outcome:'committed'});
  await engine.wakeSource('build','example');
  assert.equal(received.length,1);
  assert.equal(received[0].data.change_type,'modified');
  const receipt = dispositionReceiptBinding(receipts.find(received[0].eventId));
  const args = {receipt,operation_id:'op_'+randomBytes(16).toString('hex')};
  const {fence,claim_token} = ledger.claim({...args,intent:'classify'});
  ledger.complete({...args,fence,claim_token,disposition:{classification:'suppressed',reason:'policy_suppressed'}});
  const [result] = ledger.read({receipts:[receipt]}).dispositions;
  assert.equal(result.disposition.classification,'suppressed');
  console.log(JSON.stringify({baseline:0,restarted:true,deliveries:received.length,
    acknowledged:receipts.entries.length,classification:result.disposition.classification}));
} finally {
  engine?.pause();
  store?.close();
  rmSync(directory,{recursive:true,force:true});
}
