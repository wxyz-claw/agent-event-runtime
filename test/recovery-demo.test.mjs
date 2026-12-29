import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

test('the offline quickstart survives a lost ACK and a consumer exit with one durable effect', t => {
  const root = new URL('../', import.meta.url);
  const pkg = JSON.parse(readFileSync(new URL('package.json', root)));
  assert.equal(pkg.scripts['demo:recovery'], 'node examples/recovery.mjs');
  assert.ok(pkg.files.includes('examples/recovery.mjs'));
  const dir = mkdtempSync(join(tmpdir(), 'fresh consumer '));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const run = spawnSync(process.execPath, [fileURLToPath(new URL('examples/recovery.mjs', root))], {
    cwd: dir, env: { HOME: dir, TMPDIR: dir }, encoding: 'utf8', timeout: 15000,
  });
  assert.equal(run.status, 0, run.stderr);
  assert.deepEqual(JSON.parse(run.stdout), {
    baseline: 0, events: 1, consumerExit: 75, deliveryAttempts: 2,
    receipt: 'duplicate', acknowledged: 1, handlerAttempts: 2, effects: 1, pending: 0,
  });
  assert.deepEqual(readdirSync(dir), []);
});
