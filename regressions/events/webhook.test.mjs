import test from 'node:test';
import assert from 'node:assert/strict';
import { createHmac, randomBytes } from 'node:crypto';
import { EventEmitter } from 'node:events';
import { publicAddress, publicDestination, callbackURL, signature, signingKey, verifyCallback, webhookPost } from '../../src/events-mcp/webhook.mjs';

const key = randomBytes(32);
const SECRET = 'whsec_' + key.toString('base64');
test('Standard Webhooks signature covers exact body bytes and timestamp', () => {
  const body = '{"synthetic":true}';
  const expected = 'v1,' + createHmac('sha256', key).update('evt_test.123.' + body).digest('base64');
  assert.equal(signature(SECRET, 'evt_test', '123', body), expected);
  assert.notEqual(signature(SECRET, 'evt_test', '124', body), expected);
  for (const secret of ['secret', 'whsec_a', 'whsec_' + Buffer.alloc(23).toString('base64')]) assert.throws(() => signingKey(secret));
});
test('callback rejects credentials, plaintext, nonpublic IPv4/IPv6 and mixed DNS', async () => {
  const credentials = new URL('https://example.com');
  credentials.username = 'fixture';
  credentials.password = 'invalid';
  for (const url of ['http://example.com', credentials.href, 'https://example.com:8080', 'https://example.com/#fragment']) assert.throws(() => callbackURL(url));
  for (const ip of ['127.0.0.1','10.1.2.3','169.254.169.254','172.31.0.1','192.168.1.1','100.64.0.1','198.18.1.1','192.0.2.1','203.0.113.1','224.1.2.3','::1','::ffff:8.8.8.8','fc00::1','fe80::1','2001:db8::1','2002:808:808::']) assert.equal(publicAddress(ip), false, ip);
  for (const ip of ['8.8.8.8', '93.184.216.34', '2606:4700:4700::1111']) assert.equal(publicAddress(ip), true);
  await assert.rejects(publicDestination('https://receiver.example', async () => [{address:'8.8.8.8',family:4},{address:'127.0.0.1',family:4}]), {data:{reason:'unsafe_address'}});
});
test('verification signs unique challenges, requires 2xx and exact echo', async () => {
  const sub = {id:'sub_test',secret:SECRET,url:'https://receiver.example'};
  const challenges = [];
  const post = async (_url, headers, body) => {
    assert.equal(headers['webhook-signature'], signature(SECRET, headers['webhook-id'], headers['webhook-timestamp'], body));
    challenges.push(JSON.parse(body).challenge);
    return {ok:true,status:200,body};
  };
  await verifyCallback(sub, post); await verifyCallback(sub, post);
  assert.notEqual(challenges[0], challenges[1]);
  for (const response of [{ok:false,status:302,body:'{}'}, {ok:true,status:200,body:'{"challenge":"wrong"}'}]) {
    await assert.rejects(verifyCallback(sub, async () => response), {code:-32015,data:{reason:'challenge_failed'}});
  }
});
test('HTTPS pins each freshly resolved address, keeps TLS name, never follows redirects', async () => {
  let resolutions = 0, connections = 0;
  const resolve = async () => { resolutions++; return [{address:'93.184.216.34',family:4}]; };
  const connect = (url, options, callback) => {
    connections++; assert.equal(url.hostname, 'receiver.example'); assert.equal(options.servername, 'receiver.example'); assert.equal(options.agent, false);
    options.lookup('receiver.example', {}, (_error,address,family) => { assert.equal(address,'93.184.216.34'); assert.equal(family,4); });
    const req = new EventEmitter();
    req.end = () => { const res = new EventEmitter(); res.statusCode = 302; callback(res); res.emit('data',Buffer.from('{}')); res.emit('end'); req.emit('close'); };
    return req;
  };
  for (let i=0;i<2;i++) assert.equal((await webhookPost('https://receiver.example', {}, '{}', {resolve,connect})).status,302);
  assert.equal(resolutions,2); assert.equal(connections,2);
  await assert.rejects(webhookPost('https://receiver.example', {}, '{}', {resolve:async()=>[{address:'127.0.0.1',family:4}],connect}), {data:{reason:'unsafe_address'}});
  assert.equal(connections,2);
});
test('overall callback deadline bounds unresolved DNS before any connection starts', async () => {
  let connected=false;
  await assert.rejects(webhookPost('https://receiver.example',{},'{}',{
    resolve:()=>new Promise(()=>{}),connect:()=>{connected=true;assert.fail();},timeoutMs:20,
  }),{code:-32015,data:{reason:'timeout'}});
  assert.equal(connected,false);
});
