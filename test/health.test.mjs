import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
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

test('opens a pre-rename state marker and keeps its namespace-bound heartbeat valid', t => {
  const root = mkdtempSync(join(tmpdir(), 'event-runtime-legacy-health-'));
  t.after(() => rmSync(root, {recursive: true, force: true}));
  const state = join(root, 'state');
  initDevelopment(state);
  const current = join(state, 'subscription-dev.json');
  const legacy = JSON.parse(readFileSync(current, 'utf8'));
  legacy.format = 'agent-watch-runtime/dev-v1';
  renameSync(current, join(state, 'watch-dev.json'));
  writeFileSync(join(state, 'watch-dev.json'), JSON.stringify(legacy) + '\n');
  const dev = openDevelopment(state);
  const owner = claimWorker(dev, assert.fail);
  try {
    owner.ready();
    assert.equal(dev.namespace, legacy.namespace);
    assert.equal(deploymentHealth(dev).worker, true);
  } finally { owner.close(); }
});

test('rejects ambiguous or mismatched state marker identity', t => {
  const root = mkdtempSync(join(tmpdir(), 'event-runtime-marker-identity-'));
  t.after(() => rmSync(root, {recursive: true, force: true}));
  const state = join(root, 'state');
  initDevelopment(state);
  const current = join(state, 'subscription-dev.json');
  const record = JSON.parse(readFileSync(current, 'utf8'));
  record.format = 'agent-watch-runtime/dev-v1';
  writeFileSync(current, JSON.stringify(record));
  assert.throws(() => openDevelopment(state), /invalid_development_directory/);
  record.format = 'agent-event-runtime/dev-v1';
  writeFileSync(current, JSON.stringify(record));
  writeFileSync(join(state, 'watch-dev.json'), JSON.stringify({...record, format: 'agent-watch-runtime/dev-v1'}));
  assert.throws(() => openDevelopment(state), /invalid_development_directory/);
});
