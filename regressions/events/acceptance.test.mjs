import test from 'node:test';
import assert from 'node:assert/strict';
import {createServer} from 'node:http';
import {createHmac,timingSafeEqual} from 'node:crypto';
import {mkdtempSync,rmSync,readFileSync,existsSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {once} from 'node:events';
import {fixtureClient} from './client.mjs';
import {record,SECRET} from './helpers.mjs';

test('child stdio, independent webhook verification, restart, renewal and unsubscribe across scopes',async()=>{
const directory=mkdtempSync(join(tmpdir(),'isolated-events-acceptance-'));let client,clock=Date.now(),failedOnce=false;
const events=[],unique=new Set();let challenges=0;
const receiver=createServer(async(req,res)=>{
 try{
  const chunks=[];for await(const chunk of req)chunks.push(chunk);const body=Buffer.concat(chunks).toString('utf8');
  const id=req.headers['webhook-id'],timestamp=req.headers['webhook-timestamp'];
  assert.equal(timestamp,String(Math.floor(clock/1000)));assert.ok(req.headers['x-mcp-subscription-id']);
  const expected='v1,'+createHmac('sha256',Buffer.from(SECRET.slice(6),'base64')).update(id+'.'+timestamp+'.'+body).digest('base64');
  const actual=Buffer.from(req.headers['webhook-signature']),check=Buffer.from(expected);assert.equal(actual.length,check.length);assert.ok(timingSafeEqual(actual,check));
  const message=JSON.parse(body);
  if(message.type==='verification'){challenges++;res.writeHead(200,{'Content-Type':'application/json'});res.end(JSON.stringify({challenge:message.challenge}));return;}
  assert.equal(message.eventId,id);assert.equal(message.data.source,'synthetic');assert.equal(message.data.scope_id,'alpha');
  events.push({id,body,timestamp});if(!failedOnce){failedOnce=true;res.writeHead(503);res.end('{}');return;}
  unique.add(id);res.writeHead(200);res.end('{}');
 }catch{res.writeHead(400);res.end('{}');}
});

try{
 receiver.listen(0,'127.0.0.1');await once(receiver,'listening');const port=receiver.address().port;
 client=fixtureClient({directory,port,time:clock});
 const discovery=await client.request('server/discover');assert.ok(discovery.capabilities.events);assert.deepEqual(discovery.supportedVersions,['2026-07-28']);
 const catalog=await client.request('events/list');assert.equal(catalog.events.length,3);
 assert.deepEqual(catalog.events.find(e=>e.name==='synthetic.record.changed').payloadSchema.properties.change_type,{type:'string',enum:['created','modified']});
 const params=(change,scope='alpha')=>({name:'synthetic.record.'+change,arguments:{scope_id:scope},delivery:{mode:'webhook',url:'https://fixture.example.test',secret:SECRET}});
 const created=await client.request('events/subscribe',params('created'));await client.request('events/subscribe',params('modified'));await client.request('events/subscribe',params('created','beta'));
 await client.request('fixture/set',{records:[record('old','baseline')]});await client.request('fixture/tick');assert.equal(events.length,0);
 clock+=60000;await client.request('fixture/clock',{time:clock});await client.request('fixture/set',{records:[record('old','baseline'),record('new','v1')]});await client.request('fixture/tick');
 assert.equal(events.length,1);const saved=JSON.parse(readFileSync(join(directory,'state.json'),'utf8'));assert.equal(saved.subscriptions.find(s=>s.id===created.id).pending.length,1);
 await client.close();client=fixtureClient({directory,port,time:clock+60000});clock+=60000;await client.request('fixture/tick');assert.equal(events.length,2);assert.equal(events[0].id,events[1].id);assert.equal(events[0].body,events[1].body);assert.notEqual(events[0].timestamp,events[1].timestamp);
 await client.request('fixture/tick');assert.equal(events.length,2);
 clock+=60000;await client.request('fixture/clock',{time:clock});await client.request('fixture/set',{records:[record('old','baseline'),record('new','v2')]});await client.request('fixture/tick');assert.equal(events.length,3);assert.equal(unique.size,2);
 const status=await client.request('tools/call',{name:'events_status',arguments:{}});assert.ok(!status.content[0].text.includes(SECRET));
 for(const [change,scope] of [['created','alpha'],['modified','alpha'],['created','beta']])await client.request('events/unsubscribe',params(change,scope));
 await client.request('events/unsubscribe',params('created'));clock+=60000;await client.request('fixture/clock',{time:clock});await client.request('fixture/set',{records:[record('later','v3')]});await client.request('fixture/tick');assert.equal(events.length,3);
 const combined=await client.request('events/subscribe',params('changed'));await client.request('events/subscribe',params('changed','beta'));
 await client.request('fixture/tick');assert.equal(events.length,3,'combined baseline is quiet');
 failedOnce=false;clock+=60000;await client.request('fixture/clock',{time:clock});await client.request('fixture/set',{records:[record('later','v3'),record('combined-new','v0')]});await client.request('fixture/tick');assert.equal(events.length,4);
 const before=JSON.parse(readFileSync(join(directory,'state.json'),'utf8')).subscriptions.find(s=>s.id===combined.id);assert.equal(before.pending.length,1);
 clock+=60000;await client.request('fixture/clock',{time:clock});await client.request('events/subscribe',params('changed'));
 const renewed=JSON.parse(readFileSync(join(directory,'state.json'),'utf8')).subscriptions.find(s=>s.id===combined.id);
 assert.equal(renewed.generation,before.generation);assert.equal(renewed.configRevision,before.configRevision+1);assert.ok(renewed.expires>before.expires);
 assert.deepEqual(renewed.records,before.records);assert.deepEqual(renewed.checkpoint,before.checkpoint);assert.deepEqual(renewed.pending,before.pending);
 await client.close();client=fixtureClient({directory,port,time:clock});await client.request('fixture/tick');assert.equal(events.length,5);
 assert.equal(events[3].id,events[4].id);assert.equal(events[3].body,events[4].body);assert.notEqual(events[3].timestamp,events[4].timestamp);
 clock+=60000;await client.request('fixture/clock',{time:clock});await client.request('fixture/set',{records:[record('later','v3'),record('combined-new','v1')]});await client.request('fixture/tick');assert.equal(events.length,6);assert.equal(unique.size,4);
 assert.deepEqual(events.slice(3).map(e=>JSON.parse(e.body).data.change_type),['created','created','modified']);
 assert.ok(events.slice(3).every(e=>JSON.parse(e.body).name==='synthetic.record.changed'));
 await client.request('fixture/tick');assert.equal(events.length,6);
 for(const scope of ['alpha','beta'])await client.request('events/unsubscribe',params('changed',scope));
 await client.request('events/unsubscribe',params('changed'));clock+=60000;await client.request('fixture/clock',{time:clock});await client.request('fixture/set',{records:[record('after-stop','v0')]});await client.request('fixture/tick');assert.equal(events.length,6);
 assert.equal(JSON.parse(readFileSync(join(directory,'state.json'),'utf8')).subscriptions.length,0);assert.equal(client.stderr,'');
 assert.equal(challenges,6);
 assert.ok(!readFileSync(join(directory,'state.json'),'utf8').includes(SECRET));
}finally{
 try{await client?.close();}finally{
  if(receiver.listening)await new Promise(resolve=>receiver.close(resolve));
  rmSync(directory,{recursive:true,force:true});
 }
}
assert.equal(existsSync(directory),false);
});
