import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { initDevelopment, openDevelopment } from '../src/config.mjs';
import { claimWorker, deploymentHealth } from '../src/health.mjs';

test('a detached worker owns the state until exit and stale heartbeats fail health', t => {
  const root = mkdtempSync(join(tmpdir(), 'watch-health-'));
  t.after(() => rmSync(root, {recursive: true, force: true}));
  initDevelopment(join(root, 'state'));
  const dev = openDevelopment(join(root, 'state'));
  assert.deepEqual(deploymentHealth(dev), {healthy: false, worker: false, receiver: false, pids: {worker: null, receiver: null}});
  const owner = claimWorker(dev, assert.fail);
  try {
    assert.equal(deploymentHealth(dev).worker, false);
    owner.ready();
    assert.equal(deploymentHealth(dev).worker, true);
    assert.throws(() => claimWorker(dev, assert.fail), /worker_already_running/);
    for (const value of [
      {namespace: dev.namespace, pid: process.pid, expires: Date.now() - 1},
      {namespace: 'other', pid: process.pid, expires: Date.now() + 2000},
    ]) {
      writeFileSync(join(dev.directory, 'worker.json'), JSON.stringify(value));
      assert.equal(deploymentHealth(dev).worker, false);
    }
  } finally { owner.close(); }
  const next = claimWorker(dev, assert.fail);
  next.close();
  assert.equal(deploymentHealth(dev).worker, false);
});
