import { randomUUID } from 'node:crypto';
import { closeSync, openSync, renameSync, unlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { acquireProcessLock, activeContact, databasePath, readLocal } from './config.mjs';

const heartbeatMs = 2000;
const validForMs = 10000;

function workerPid(dev) {
  try {
    const record = JSON.parse(readLocal(join(dev.directory, 'worker.json'), 512));
    const now = Date.now();
    if (record.namespace !== dev.namespace || !Number.isSafeInteger(record.pid) || record.pid <= 0 ||
        !Number.isSafeInteger(record.expires) || record.expires <= now || record.expires > now + validForMs) return null;
    process.kill(record.pid, 0);
    return record.pid;
  } catch { return null; }
}

/** Check signs of life without opening either application database or running adapter code. */
export function deploymentHealth(dev) {
  const pids = {worker: workerPid(dev), receiver: activeContact(dev.directory, dev.namespace, dev.key)?.pid ?? null};
  const worker = Boolean(pids.worker);
  const receiver = Boolean(pids.receiver);
  return {healthy: worker && receiver, worker, receiver, pids};
}

export function claimWorker(dev, onFault) {
  // Pre-existing installations acquire this file on first use without a state migration.
  try { closeSync(openSync(join(dev.directory, 'worker.lock'), 'wx', 0o600)); }
  catch (error) { if (error.code !== 'EEXIST') throw error; }
  const ownership = acquireProcessLock(databasePath(dev.directory, 'worker.lock'), 'worker_already_running');
  const record = join(dev.directory, 'worker.json');
  const next = join(dev.directory, '.worker-' + randomUUID() + '.tmp');
  let timer;
  let closed = false;
  function refresh() {
    const data = {namespace: dev.namespace, pid: process.pid, expires: Date.now() + validForMs};
    writeFileSync(next, JSON.stringify(data), {mode: 0o600, flag: 'wx'});
    renameSync(next, record);
  }
  function close() {
    if (closed) return;
    closed = true;
    clearInterval(timer);
    try {
      for (const file of [next, record]) {
        try { unlinkSync(file); }
        catch (error) { if (error.code !== 'ENOENT') throw error; }
      }
    } finally { ownership.close(); }
  }
  function ready() {
    if (closed || timer) throw Error('worker_heartbeat_failed');
    refresh();
    timer = setInterval(() => {
      try { refresh(); }
      catch {
        clearInterval(timer);
        onFault(Error('worker_heartbeat_failed'));
      }
    }, heartbeatMs);
  }
  return {ready, close};
}
