import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { initDevelopment } from '../src/config.mjs';
import { parseServiceArgs, renderLaunchAgent, renderSystemdUnit, serviceManager } from '../src/service-manager.mjs';

function fixture() {
  const root = mkdtempSync(join(tmpdir(), 'event-runtime-service-test-'));
  return {root, home: join(root, 'home'), state: join(root, 'durable-state'), node: process.execPath,
    cli: join(process.cwd(), 'bin/subscription.mjs'), close: () => rmSync(root, {recursive: true, force: true})};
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
  assert.match(plist, /agent-event-runtime-service-v1/);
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
    const worker = join(f.home, '.config', 'systemd', 'user', 'agent-event-runtime-research-worker.service');
    const receiver = join(f.home, '.config', 'systemd', 'user', 'agent-event-runtime-research-receiver.service');
    assert.match(readFileSync(worker, 'utf8'), /ExecStart=.*"worker"/);
    assert.match(readFileSync(receiver, 'utf8'), /ExecStart=.*"receive"/);
    const again = await serviceManager('install', options);
    assert.equal(again.state, f.state);
    const config = await serviceManager('mcp-config', {name: 'research', platform: 'linux', home: f.home});
    assert.deepEqual(config.mcpServers['agent-event-runtime'], {command: f.node, args: [f.cli, 'serve', f.state]});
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
    writeFileSync(join(directory, 'agent-event-runtime-default-worker.service'), '[Service]\nExecStart=unrelated\n');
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
    assert.equal(readFileSync(join(f.state, 'subscription-dev.json'), 'utf8').includes('agent-event-runtime/dev-v1'), true);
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
    assert.equal((await serviceManager('mcp-config', {name: 'stable', platform: 'linux', home: f.home})).mcpServers['agent-event-runtime'].args[2], f.state);
    await assert.rejects(serviceManager('install', {...base, state: join(f.root, 'other-state')}), /service_state_conflict/);
  } finally { f.close(); }
});

test('upgrades a legacy Linux installation in place without creating duplicate jobs', async () => {
  const f = fixture();
  try {
    const name = 'upgrade';
    const state = join(f.home, '.local', 'state', 'agent-watch', name);
    mkdirSync(join(f.home, '.local', 'state', 'agent-watch'), {recursive: true});
    initDevelopment(state);
    const markerFile = join(state, 'subscription-dev.json');
    const legacyInstance = JSON.parse(readFileSync(markerFile, 'utf8'));
    legacyInstance.format = 'agent-watch-runtime/dev-v1';
    renameSync(markerFile, join(state, 'watch-dev.json'));
    writeFileSync(join(state, 'watch-dev.json'), JSON.stringify(legacyInstance) + '\n');

    const legacyConfig = join(f.home, '.config', 'agent-watch', 'services');
    const legacyUnits = join(f.home, '.config', 'systemd', 'user');
    mkdirSync(legacyConfig, {recursive: true});
    mkdirSync(legacyUnits, {recursive: true});
    const units = ['worker', 'receiver'].map(role => `agent-watch-${name}-${role}.service`);
    const metadata = {marker: 'agent-watch-service-v1', name, state, node: f.node,
      cli: join(process.cwd(), 'bin/watch.mjs'), manager: 'systemd', definitions: units.map((unit, index) => ({
        path: join(legacyUnits, unit), unit, verb: index === 0 ? 'worker' : 'receive',
      }))};
    writeFileSync(join(legacyConfig, `${name}.json`), JSON.stringify(metadata));
    for (const [index, unit] of units.entries()) {
      writeFileSync(join(legacyUnits, unit), `# agent-watch-service-v1\nExecStart="${f.node}" "${metadata.cli}" "${index ? 'receive' : 'worker'}" "${state}"\n`);
    }

    const calls = [];
    const runCommand = (cmd, args) => { calls.push([cmd, args]); return fakeRun(f.node)(cmd, args); };
    const result = await serviceManager('install', {name, platform: 'linux', home: f.home,
      node: f.node, cli: join(process.cwd(), 'bin/subscription.mjs'), runCommand, healthTimeoutMs: 0});
    assert.equal(result.state, state);
    assert.ok(calls.some(([, args]) => args[1] === 'stop' && args.includes('agent-watch-upgrade-worker.service')));
    assert.ok(calls.some(([, args]) => args[1] === 'start' && args.includes('agent-watch-upgrade-receiver.service')));
    assert.match(readFileSync(join(legacyUnits, units[0]), 'utf8'), /bin\/subscription\.mjs/);
    assert.equal(readFileSync(join(legacyConfig, `${name}.json`), 'utf8').includes('agent-event-runtime-service-v1'), true);
    assert.equal(readFileSync(join(state, 'watch-dev.json'), 'utf8').includes('agent-watch-runtime/dev-v1'), true);
    assert.equal(existsSync(join(state, 'subscription-dev.json')), false);
    assert.equal(existsSync(join(f.home, '.config', 'agent-event-runtime', 'services', `${name}.json`)), false);
    const config = await serviceManager('mcp-config', {name, platform: 'linux', home: f.home});
    assert.deepEqual(config.mcpServers['agent-event-runtime'].args, [join(process.cwd(), 'bin/subscription.mjs'), 'serve', state]);
  } finally { f.close(); }
});

test('partial legacy jobs without metadata retain the legacy default state', async () => {
  const f = fixture();
  try {
    const name = 'partial';
    const state = join(f.home, '.local', 'state', 'agent-watch', name);
    mkdirSync(join(f.home, '.local', 'state', 'agent-watch'), {recursive: true});
    initDevelopment(state);
    const record = JSON.parse(readFileSync(join(state, 'subscription-dev.json'), 'utf8'));
    record.format = 'agent-watch-runtime/dev-v1';
    renameSync(join(state, 'subscription-dev.json'), join(state, 'watch-dev.json'));
    writeFileSync(join(state, 'watch-dev.json'), JSON.stringify(record));
    const unitsPath = join(f.home, '.config', 'systemd', 'user');
    mkdirSync(unitsPath, {recursive: true});
    writeFileSync(join(unitsPath, `agent-watch-${name}-worker.service`), '# agent-watch-service-v1\n');
    const result = await serviceManager('install', {name, platform: 'linux', home: f.home,
      node: f.node, cli: f.cli, runCommand: fakeRun(f.node), healthTimeoutMs: 0});
    assert.equal(result.state, state);
    assert.equal(existsSync(join(f.home, '.local', 'state', 'agent-event-runtime', name)), false);
    assert.equal(existsSync(join(f.home, '.config', 'agent-watch', 'services', `${name}.json`)), true);
  } finally { f.close(); }
});

test('orphaned legacy jobs require the unknown custom state path before mutation', async () => {
  const f = fixture();
  try {
    const name = 'orphaned';
    const unitsPath = join(f.home, '.config', 'systemd', 'user');
    mkdirSync(unitsPath, {recursive: true});
    writeFileSync(join(unitsPath, `agent-watch-${name}-worker.service`), '# agent-watch-service-v1\n');
    const calls = [];
    const runCommand = (cmd, args) => { calls.push([cmd, args]); return fakeRun(f.node)(cmd, args); };
    await assert.rejects(serviceManager('install', {name, platform: 'linux', home: f.home,
      node: f.node, cli: f.cli, runCommand, healthTimeoutMs: 0}), /state_required_for_legacy_install/);
    assert.deepEqual(calls, []);
    const result = await serviceManager('install', {name, platform: 'linux', home: f.home,
      state: f.state, node: f.node, cli: f.cli, runCommand, healthTimeoutMs: 0});
    assert.equal(result.state, f.state);
    assert.ok(calls.some(([, args]) => args.includes(`agent-watch-${name}-worker.service`)));
  } finally { f.close(); }
});

test('refuses to choose between coexisting legacy and current service installations', async () => {
  const f = fixture();
  try {
    const name = 'ambiguous';
    await serviceManager('install', {name, platform: 'linux', home: f.home, state: f.state,
      node: f.node, cli: f.cli, runCommand: fakeRun(f.node), healthTimeoutMs: 0});
    const legacyConfig = join(f.home, '.config', 'agent-watch', 'services');
    mkdirSync(legacyConfig, {recursive: true});
    writeFileSync(join(legacyConfig, `${name}.json`), JSON.stringify({marker: 'agent-watch-service-v1', name,
      state: f.state, node: f.node, cli: f.cli, manager: 'systemd', definitions: [{}, {}]}));
    await assert.rejects(serviceManager('status', {name, platform: 'linux', home: f.home}), /service_layout_conflict/);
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
        const label = `gui/501/com.agent-event-runtime.reload.${serviceTarget}`;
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
