import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseServiceArgs, renderLaunchAgent, renderSystemdUnit, serviceManager } from '../src/service-manager.mjs';

function fixture() {
  const root = mkdtempSync(join(tmpdir(), 'watch-service-test-'));
  return {root, home: join(root, 'home'), state: join(root, 'durable-state'), node: process.execPath,
    cli: join(process.cwd(), 'bin/watch.mjs'), close: () => rmSync(root, {recursive: true, force: true})};
}

function fakeRun(node) {
  return (command, args) => {
    if (command === node && args[1] === 'health') return JSON.stringify({healthy: true, worker: true,
      receiver: true, pids: {worker: 123, receiver: 123}});
    if (command === 'systemctl' && args[1] === 'show') return '123';
    return '';
  };
}

test('parses service names and requires absolute install state', () => {
  assert.deepEqual(parseServiceArgs(['install', '--name', 'research-2', '--state', '/tmp/state']),
    {command: 'install', name: 'research-2', state: '/tmp/state'});
  assert.throws(() => parseServiceArgs(['install', '--state', 'relative']), /state_must_be_absolute/);
  assert.throws(() => parseServiceArgs(['status', '--name', '../other']), /invalid_service_name/);
});

test('renders anchored launchd and systemd jobs with restart policy', () => {
  const plist = renderLaunchAgent('label', '/opt/node', '/a path/watch.mjs', 'worker', '/state here');
  assert.match(plist, /<key>KeepAlive<\/key><true\/>/);
  assert.match(plist, /agent-watch-service-v1/);
  assert.match(plist, /<string>\/state here<\/string>/);
  const unit = renderSystemdUnit('worker', '/opt/node', '/a path/watch.mjs', 'worker', '/state here');
  assert.match(unit, /Restart=always/);
  assert.match(unit, /ExecStart="\/opt\/node" "\/a path\/watch.mjs" "worker" "\/state here"/);
});

test('installs isolated user units, reuses state, and produces matching MCP config', async () => {
  const f = fixture();
  try {
    const calls = [];
    const runCommand = (cmd, args) => { calls.push([cmd, args]); return fakeRun(f.node)(cmd, args); };
    const options = {name: 'research', platform: 'linux', home: f.home, state: f.state, node: f.node, cli: f.cli, runCommand, healthTimeoutMs: 0};
    const installed = await serviceManager('install', options);
    assert.equal(installed.state, f.state);
    const worker = join(f.home, '.config', 'systemd', 'user', 'agent-watch-research-worker.service');
    const receiver = join(f.home, '.config', 'systemd', 'user', 'agent-watch-research-receiver.service');
    assert.match(readFileSync(worker, 'utf8'), /ExecStart=.*"worker"/);
    assert.match(readFileSync(receiver, 'utf8'), /ExecStart=.*"receive"/);
    const again = await serviceManager('install', options);
    assert.equal(again.state, f.state);
    const config = await serviceManager('mcp-config', {name: 'research', platform: 'linux', home: f.home});
    assert.deepEqual(config.mcpServers['agent-watch'], {command: f.node, args: [f.cli, 'serve', f.state]});
    assert.equal(calls.filter(x => x[1][1] === 'daemon-reload').length, 2);
    assert.ok(calls.some(x => x[1][1] === 'enable'));
    assert.ok(calls.some(x => x[1][1] === 'start'));
  } finally { f.close(); }
});

test('status fails unless both user jobs and both health checks are good', async () => {
  const f = fixture();
  try {
    const base = {name: 'status-check', platform: 'linux', home: f.home, state: f.state, node: f.node, cli: f.cli};
    await serviceManager('install', {...base, runCommand: fakeRun(f.node), healthTimeoutMs: 0});
    let activeCount = 0;
    const partial = await serviceManager('status', {...base, runCommand: (cmd, args) => {
      if (cmd === 'systemctl' && args[1] === 'show') return activeCount++ === 0 ? '123' : '0';
      return JSON.stringify({healthy: true, worker: true, receiver: true, pids: {worker: 123, receiver: 123}});
    }});
    assert.equal(partial.processes.filter(x => x.active).length, 1);
    assert.equal(partial.ok, false);
    const complete = await serviceManager('status', {...base, runCommand: fakeRun(f.node)});
    assert.equal(complete.ok, true);
  } finally { f.close(); }
});

test('installation refuses to replace unrelated manager definitions', async () => {
  const f = fixture();
  try {
    const directory = join(f.home, '.config', 'systemd', 'user');
    mkdirSync(directory, {recursive: true});
    writeFileSync(join(directory, 'agent-watch-default-worker.service'), '[Service]\nExecStart=unrelated\n');
    await assert.rejects(serviceManager('install', {platform: 'linux', home: f.home, state: f.state,
      node: f.node, cli: f.cli}), /service_definition_conflict/);
  } finally { f.close(); }
});

test('uninstall removes managed definitions and preserves durable state', async () => {
  const f = fixture();
  try {
    const base = {name: 'remove-me', platform: 'linux', home: f.home, state: f.state,
      node: f.node, cli: f.cli, healthTimeoutMs: 0, runCommand: fakeRun(f.node)};
    await serviceManager('install', base);
    const result = await serviceManager('uninstall', {...base, state: undefined,
      runCommand: () => ''});
    assert.equal(result.uninstalled, true);
    assert.equal(readFileSync(join(f.state, 'watch-dev.json'), 'utf8').includes('agent-watch-runtime/dev-v1'), true);
    await assert.rejects(serviceManager('status', {name: 'remove-me', platform: 'linux', home: f.home}), /service_not_installed/);
  } finally { f.close(); }
});

test('reinstall reuses saved state, restarts old jobs, and refuses state rebinding', async () => {
  const f = fixture();
  try {
    const calls = [];
    const runCommand = (cmd, args) => { calls.push([cmd, args]); return fakeRun(f.node)(cmd, args); };
    const base = {name: 'stable', platform: 'linux', home: f.home, state: f.state,
      node: f.node, cli: f.cli, healthTimeoutMs: 0, runCommand};
    await serviceManager('install', base);
    calls.length = 0;
    await serviceManager('install', {...base, state: undefined});
    assert.ok(calls.some(([, args]) => args[1] === 'stop'));
    assert.equal((await serviceManager('mcp-config', {name: 'stable', platform: 'linux', home: f.home})).mcpServers['agent-watch'].args[2], f.state);
    await assert.rejects(serviceManager('install', {...base, state: join(f.root, 'other-state')}), /service_state_conflict/);
  } finally { f.close(); }
});

test('launchd waits for asynchronous unload and retries bootstrap after errno-like failures', async () => {
  const f = fixture();
  try {
    const loaded = new Set();
    const pendingUnload = new Map();
    let installs = 0;
    let secondWorkerBootstrap = 0;
    const runCommand = (cmd, args) => {
      if (cmd === f.node && args[1] === 'health') return JSON.stringify({healthy: true, worker: true,
        receiver: true, pids: {worker: 123, receiver: 123}});
      if (cmd !== 'launchctl') return '';
      const op = args[0];
      const target = args[1];
      if (op === 'print' && target.startsWith('gui/')) {
        if ((pendingUnload.get(target) ?? 0) > 0) {
          pendingUnload.set(target, pendingUnload.get(target) - 1);
          return `path = ${f.cli}\nstate = ${f.state}\npid = 123`;
        }
        if (loaded.has(target)) return `path = ${f.cli}\nstate = ${f.state}\npid = 123`;
        throw Error('service_not_loaded');
      }
      if (op === 'bootout') {
        loaded.delete(target);
        pendingUnload.set(target, 1);
        return '';
      }
      if (op === 'bootstrap') {
        const plist = args[2];
        const serviceTarget = [...['worker', 'receiver']].find(role => plist.endsWith(`.${role}.plist`));
        const label = `gui/501/com.agent-watch.reload.${serviceTarget}`;
        if (installs > 0 && serviceTarget === 'worker' && secondWorkerBootstrap++ === 0) throw Error('EIO');
        loaded.add(label);
        return '';
      }
      return '';
    };
    const base = {name: 'reload', platform: 'darwin', home: f.home, state: f.state, node: f.node,
      cli: f.cli, env: {UID: '501'}, runCommand, healthTimeoutMs: 0};
    await serviceManager('install', base);
    installs++;
    const updated = await serviceManager('install', {...base, state: undefined});
    assert.equal(updated.ok, true);
    assert.equal(secondWorkerBootstrap, 2);
  } finally { f.close(); }
});
