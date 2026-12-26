import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { lookup } from 'node:dns/promises';
import { request } from 'node:https';
import { isIP } from 'node:net';

export class EventError extends Error {
  constructor(code, reason) { super(reason); this.code = code; this.data = { reason }; }
}
export function signingKey(secret) {
  if (typeof secret !== 'string' || !/^whsec_[A-Za-z0-9+/]+={0,2}$/.test(secret)) throw new EventError(-32602, 'invalid_secret');
  const encoded = secret.slice(6), key = Buffer.from(encoded, 'base64');
  if (key.length < 24 || key.length > 64 || key.toString('base64') !== encoded) throw new EventError(-32602, 'invalid_secret');
  return key;
}
export function signature(secret, id, timestamp, body) {
  return 'v1,' + createHmac('sha256', signingKey(secret)).update(`${id}.${timestamp}.${body}`).digest('base64');
}
export function callbackURL(value) {
  let url;
  try { url = new URL(value); } catch { throw new EventError(-32015, 'invalid_url'); }
  if (url.protocol !== 'https:' || url.username || url.password || url.hash || (url.port && url.port !== '443')) throw new EventError(-32015, 'invalid_url');
  return url;
}
// Conservative public-address policy, including IPv4-mapped IPv6, metadata,
// documentation, multicast, transition, and special-purpose networks.
export function publicAddress(address) {
  if (isIP(address) === 4) {
    const [a,b,c] = address.split('.').map(Number);
    return !(a === 0 || a === 10 || a === 127 || a >= 224 ||
      (a === 100 && b >= 64 && b <= 127) || (a === 169 && b === 254) ||
      (a === 172 && b >= 16 && b <= 31) || (a === 192 && (b === 0 || b === 168 || (b === 88 && c === 99))) ||
      (a === 198 && (b === 18 || b === 19 || (b === 51 && c === 100))) || (a === 203 && b === 0 && c === 113));
  }
  if (isIP(address) !== 6) return false;
  const lower = address.toLowerCase();
  // Restrict to global unicast; exclude 2001 special assignments, 6to4,
  // documentation and segment-routing reserved space. No mapped addresses.
  return /^[23][0-9a-f]{3}:/.test(lower) && !/^2001:|^2002:|^3fff:/.test(lower);
}
export async function publicDestination(value, resolve = lookup) {
  const url = callbackURL(value);
  const hostname = url.hostname.replace(/^\[|\]$/g, '');
  const addresses = isIP(hostname) ? [{ address: hostname, family: isIP(hostname) }] : await resolve(hostname, { all: true, verbatim: true });
  if (!addresses.length || addresses.some(x => !publicAddress(x.address))) throw new EventError(-32015, 'unsafe_address');
  return { url, hostname, ...addresses[0] };
}
// Resolve afresh on EVERY attempt and pin the HTTPS socket to the validated IP.
// TLS/Host continue using the original hostname. Never follow a redirect.
export async function webhookPost(value, headers, body, { resolve = lookup, connect = request, timeoutMs = 10000 } = {}) {
  let destination;
  const deadline = Date.now() + timeoutMs;
  let dnsTimer;
  try { destination = await Promise.race([
    publicDestination(value, resolve),
    new Promise((_resolve, reject) => { dnsTimer = setTimeout(() => reject(new EventError(-32015, 'timeout')), timeoutMs); }),
  ]); }
  catch (error) { if (error instanceof EventError) throw error; throw new EventError(-32015, 'dns_failed'); }
  finally { clearTimeout(dnsTimer); }
  const { url, hostname, address, family } = destination;
  return new Promise((resolveResponse, reject) => {
    const req = connect(url, {
      method: 'POST', agent: false, servername: hostname,
      lookup: (_host, options, done) => options?.all ? done(null, [{ address, family }]) : done(null, address, family),
      headers: { ...headers, 'Content-Length': Buffer.byteLength(body) },
    }, res => {
      let bytes = 0, chunks = [];
      res.on('data', chunk => {
        bytes += chunk.length;
        if (bytes > 65536) { res.destroy(); req.destroy(new EventError(-32015, 'response_too_large')); }
        else chunks.push(chunk);
      });
      res.on('error', () => reject(new EventError(-32015, 'network_failed')));
      res.on('end', () => {
        const status = res.statusCode;
        resolveResponse({ status, ok: status >= 200 && status < 300,
          ...([429,503].includes(status) && typeof res.headers?.['retry-after']==='string' ? {retryAfter:res.headers['retry-after']} : {}),
          body: Buffer.concat(chunks).toString('utf8') });
      });
    });
    const timer = setTimeout(() => req.destroy(new EventError(-32015, 'timeout')), Math.max(1, deadline - Date.now()));
    req.on('close', () => clearTimeout(timer));
    req.on('error', error => reject(error instanceof EventError ? error : new EventError(-32015, 'network_failed')));
    req.end(body);
  });
}
export function signedHeaders(sub, id, body, now) {
  const timestamp = String(Math.floor(now / 1000));
  const signatures = [signature(sub.secret, id, timestamp, body)];
  if (sub.previousSecret && sub.rotateUntil > now) signatures.push(signature(sub.previousSecret, id, timestamp, body));
  return { 'Content-Type': 'application/json', 'webhook-id': id, 'webhook-timestamp': timestamp,
    'webhook-signature': signatures.join(' '), 'X-MCP-Subscription-Id': sub.id };
}
export async function verifyCallback(sub, post = webhookPost, now = Date.now()) {
  const challenge = randomBytes(32).toString('base64url');
  const id = 'verification_' + randomBytes(16).toString('hex');
  const body = JSON.stringify({ type: 'verification', challenge });
  const response = await post(sub.url, signedHeaders(sub, id, body, now), body);
  let echoed;
  try { echoed = JSON.parse(response.body).challenge; } catch { /* categorized below */ }
  const a = Buffer.from(challenge), b = Buffer.from(typeof echoed === 'string' ? echoed : '');
  if (!response.ok || a.length !== b.length || !timingSafeEqual(a, b)) throw new EventError(-32015, 'challenge_failed');
}
