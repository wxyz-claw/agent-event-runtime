import { createHash, createHmac, timingSafeEqual } from 'node:crypto';
import { createServer } from 'node:http';
import { unknownOptions } from './options.mjs';

const options = new Set(['runtime','sourceId','subscriptionId','keyId','key','requestsPerMinute']);
const id = value => typeof value === 'string' && /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(value);
const local = address => address === '127.0.0.1' || address === '::ffff:127.0.0.1';
const statuses = {accepted:202,duplicate:200,conflict:409,gone:410,busy:503};
const stale = Symbol('stale');
const maxBytes = 65_536;

function reply(res, status) {
  res.writeHead(status, {'content-length':0,connection:'close'});
  res.end();
}

function single(req, name) {
  const values = req.headersDistinct[name];
  return values?.length === 1 ? values[0] : undefined;
}

// Construct one unbound, loopback-only server per operator-selected push subscription.
// The signed bytes are opaque. A request can never select a route, consumer or source.
export function createWebhookSource(config) {
  if (!config || unknownOptions(config,options)) throw Error('invalid_webhook_source');
  const {runtime,sourceId,subscriptionId,keyId,key,requestsPerMinute = 60} = config;
  const store = runtime?.store;
  if (!id(sourceId) || !id(subscriptionId) || !id(keyId) ||
      !Buffer.isBuffer(key) || key.length < 32 || key.length > 256 ||
      !Number.isSafeInteger(requestsPerMinute) || requestsPerMinute < 1 || requestsPerMinute > 600 ||
      runtime?.sources?.get(sourceId) !== null || typeof store?.acceptPush !== 'function' ||
      !store.one('PRAGMA database_list')?.file) throw Error('invalid_webhook_source');
  const binding = store.controlRow(subscriptionId);
  if (binding.source_id !== sourceId || binding.mode !== 'emitted' || binding.next_read_ms !== null) {
    throw Error('invalid_webhook_source');
  }
  const secret = Buffer.from(key);
  const arrivals = [];
  function now() {
    const value = runtime.now();
    if (!Number.isSafeInteger(value) || value < 0) throw Error('invalid_clock');
    return value;
  }

  const server = createServer({
    maxHeaderSize:4096,requestTimeout:5000,headersTimeout:5000,connectionsCheckingInterval:500,
  }, (req,res) => {
    req.on('error', () => res.destroy());
    if (!local(req.socket.remoteAddress) || !local(req.socket.localAddress)) return reply(res,403);
    let at;
    try { at = now(); } catch { return reply(res,503); }
    while (arrivals.length && arrivals[0] <= at - 60_000) arrivals.shift();
    if (arrivals.length >= requestsPerMinute) return reply(res,429);
    arrivals.push(at);
    if (req.method !== 'POST' || req.url !== '/events') return reply(res,404);
    if (req.headers['content-encoding'] !== undefined || req.headers['transfer-encoding'] !== undefined) {
      return reply(res,415);
    }
    const length = single(req,'content-length');
    if (!/^[1-9]\d*$/.test(length ?? '')) return reply(res,400);
    if (Number(length) > maxBytes) return reply(res,413);
    const eventId = single(req,'x-event-id');
    const stamp = single(req,'x-event-timestamp');
    const signature = single(req,'x-event-signature');
    if (single(req,'x-event-key-id') !== keyId || !id(eventId) ||
        !/^(0|[1-9]\d{0,15})$/.test(stamp ?? '') || !Number.isSafeInteger(Number(stamp)) ||
        Math.abs(at - Number(stamp)) > 300_000 || !/^[0-9a-f]{64}$/.test(signature ?? '')) {
      return reply(res,401);
    }
    const mac = createHmac('sha256',secret)
      .update(['agent-event-source-v1',sourceId,subscriptionId,keyId,eventId,stamp,''].join('\n'));
    const hash = createHash('sha256');
    let size = 0;
    req.on('data', chunk => {
      if (res.writableEnded) return;
      size += chunk.length;
      if (size > maxBytes) return reply(res,413);
      mac.update(chunk);
      hash.update(chunk);
    });
    req.on('end', () => {
      if (res.writableEnded || res.destroyed) return;
      if (!req.complete || size !== Number(length)) return reply(res,400);
      if (!timingSafeEqual(mac.digest(),Buffer.from(signature,'hex'))) return reply(res,401);
      try {
        if (runtime.store !== store || runtime.sources.get(sourceId) !== null) return reply(res,503);
        const sha256 = hash.digest('hex');
        const result = store.acceptPush(sourceId,subscriptionId,{
          version:1,contract:'source_emitted',coverage:'complete',authority:'authoritative',
          source_event_id:eventId,value:{sha256,bytes:size},
          evidence:{snapshot_digest:sha256,snapshot_bytes:size,history_complete:false},
        }, () => {
          // SQLite may have waited for a writer. Check freshness again under its lock.
          const time = now();
          if (Math.abs(time - Number(stamp)) > 300_000) throw stale;
          return time;
        });
        reply(res,statuses[result] ?? 503);
      } catch (error) {
        reply(res,error === stale ? 401 : 503);
      }
    });
  });
  // Reject oversized headers by byte count without silently truncating duplicates.
  server.maxHeadersCount = 0;
  server.maxConnections = 16;
  server.maxRequestsPerSocket = 1;
  server.setTimeout(5000,socket => socket.destroy());
  server.on('checkContinue',(_req,res) => reply(res,417));
  server.on('clientError',(_error,socket) => socket.destroy());
  return server;
}
