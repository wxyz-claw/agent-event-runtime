import { randomUUID } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { existsSync, lstatSync, mkdirSync, readFileSync, realpathSync, renameSync, rmSync, unlinkSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { initDevelopment, openDevelopment } from './config.mjs';

const namePattern = /^[a-z][a-z0-9-]{0,39}$/;
const marker = 'agent-event-runtime-service-v1';
const legacyMarker = 'agent-watch-service-v1';

export function serviceName(value = 'default') {
  if (typeof value !== 'string' || !namePattern.test(value)) throw Error('invalid_service_name');
  return value;
}

export function parseServiceArgs(argv) {
  const [command, ...args] = argv;
  if (!['install', 'start', 'stop', 'restart', 'status', 'mcp-config', 'uninstall'].includes(command)) {
    throw Error('usage');
  }
  let state, name = 'default';
  let sawName = false;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--state' && command === 'install' && !state && args[i + 1]) state = args[++i];
    else if (args[i] === '--name' && !sawName && args[i + 1]) { name = args[++i]; sawName = true; }
    else throw Error('usage');
  }
  if (command === 'install' && state && !state.startsWith('/')) throw Error('state_must_be_absolute');
  return {command, state, name: serviceName(name)};
}

function safeDirectory(path) {
  mkdirSync(path, {recursive: true, mode: 0o700});
  const stat = lstatSync(path);
  if (!stat.isDirectory() || stat.isSymbolicLink()) throw Error('unsafe_service_directory');
}

function readMetadata(path, expectedName) {
  const stat = lstatSync(path, {throwIfNoEntry: false});
  if (!stat) throw Error('service_not_installed');
  if (!stat.isFile() || stat.isSymbolicLink() || stat.nlink !== 1) throw Error('unsafe_service_definition');
  let data;
  try { data = JSON.parse(readFileSync(path, 'utf8')); } catch { throw Error('unsafe_service_definition'); }
  if (![marker, legacyMarker].includes(data.marker) || data.name !== expectedName ||
      typeof data.state !== 'string' || !data.state.startsWith('/') ||
      typeof data.node !== 'string' || !data.node.startsWith('/') ||
      typeof data.cli !== 'string' || !data.cli.startsWith('/')) throw Error('unsafe_service_definition');
  return data;
}

function xml(value) {
  return value.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;').replaceAll("'", '&apos;');
}

function systemdToken(value) {
  if (/[\r\n\0]/.test(value)) throw Error('unsafe_service_path');
  return '"' + value.replaceAll('\\', '\\\\').replaceAll('"', '\\"')
    .replaceAll('$', '$$').replaceAll('%', '%%') + '"';
}

export function renderLaunchAgent(label, node, cli, verb, state) {
  return `<?xml version="1.0" encoding="UTF-8"?>\n<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">\n<!-- ${marker} -->\n<plist version="1.0"><dict>\n<key>Label</key><string>${xml(label)}</string>\n<key>ProgramArguments</key><array>${[node, cli, verb, state].map(value => `<string>${xml(value)}</string>`).join('')}</array>\n<key>RunAtLoad</key><true/><key>KeepAlive</key><true/><key>Umask</key><integer>63</integer><key>ProcessType</key><string>Background</string>\n</dict></plist>\n`;
}

export function renderSystemdUnit(description, node, cli, verb, state) {
  return `[Unit]\nDescription=${description}\n# ${marker}\n\n[Service]\nType=simple\nExecStart=${[node, cli, verb, state].map(systemdToken).join(' ')}\nRestart=always\nRestartSec=2\nUMask=0077\n\n[Install]\nWantedBy=default.target\n`;
}

function pathsFor(platform, home, name, legacy = false) {
  if (platform === 'darwin') {
    const support = join(home, 'Library', 'Application Support', legacy ? 'Agent Watch' : 'Agent Event Runtime', 'services');
    const agents = join(home, 'Library', 'LaunchAgents');
    const prefix = `${legacy ? 'com.agent-watch' : 'com.agent-event-runtime'}.${name}`;
    return {metadata: join(support, `${name}.json`), definitions: [
      {path: join(agents, `${prefix}.worker.plist`), label: `${prefix}.worker`, verb: 'worker'},
      {path: join(agents, `${prefix}.receiver.plist`), label: `${prefix}.receiver`, verb: 'receive'},
    ], manager: 'launchd'};
  }
  if (platform === 'linux') {
    const config = join(home, '.config', legacy ? 'agent-watch' : 'agent-event-runtime', 'services');
    const units = join(home, '.config', 'systemd', 'user');
    return {metadata: join(config, `${name}.json`), definitions: [
      {path: join(units, `${legacy ? 'agent-watch' : 'agent-event-runtime'}-${name}-worker.service`), unit: `${legacy ? 'agent-watch' : 'agent-event-runtime'}-${name}-worker.service`, verb: 'worker'},
      {path: join(units, `${legacy ? 'agent-watch' : 'agent-event-runtime'}-${name}-receiver.service`), unit: `${legacy ? 'agent-watch' : 'agent-event-runtime'}-${name}-receiver.service`, verb: 'receive'},
    ], manager: 'systemd'};
  }
  throw Error('unsupported_platform');
}

function definitionText(manager, item, node, cli, state) {
  return manager === 'launchd'
    ? renderLaunchAgent(item.label, node, cli, item.verb, state)
    : renderSystemdUnit(`Agent Event Runtime ${item.verb}`, node, cli, item.verb, state);
}

function installFile(path, content, owns) {
  const old = lstatSync(path, {throwIfNoEntry: false});
  if (old && (!old.isFile() || old.isSymbolicLink() || old.nlink !== 1 || !owns(readFileSync(path, 'utf8')))) {
    throw Error('service_definition_conflict');
  }
  const temporary = `${path}.tmp-${randomUUID()}`;
  try {
    writeFileSync(temporary, content, {flag: 'wx', mode: 0o600});
    renameSync(temporary, path);
  } finally {
    rmSync(temporary, {force: true});
  }
}

function preflightFile(path, owns) {
  const stat = lstatSync(path, {throwIfNoEntry: false});
  if (!stat) return false;
  if (!stat.isFile() || stat.isSymbolicLink() || stat.nlink !== 1 || !owns(readFileSync(path, 'utf8'))) {
    throw Error('service_definition_conflict');
  }
  return true;
}

function managedMetadata(path, name) {
  const stat = lstatSync(path, {throwIfNoEntry: false});
  if (!stat) return null;
  const data = readMetadata(path, name);
  if (!['launchd', 'systemd'].includes(data.manager) || !Array.isArray(data.definitions) || data.definitions.length !== 2) {
    throw Error('unsafe_service_definition');
  }
  return data;
}

function selectPaths(platform, home, name) {
  const fresh = pathsFor(platform, home, name);
  const legacy = pathsFor(platform, home, name, true);
  const oldMetadata = managedMetadata(legacy.metadata, name);
  const freshMetadata = managedMetadata(fresh.metadata, name);
  function hasOwnedDefinitions(paths) {
    return paths.definitions.some(item => {
      const stat = lstatSync(item.path, {throwIfNoEntry: false});
      if (!stat) return false;
      if (!stat.isFile() || stat.isSymbolicLink() || stat.nlink !== 1) return false;
      const text = readFileSync(item.path, 'utf8');
      return text.includes(legacyMarker) || text.includes(marker);
    });
  }
  const oldDefinitions = hasOwnedDefinitions(legacy);
  const freshDefinitions = hasOwnedDefinitions(fresh);
  const hasLegacyInstall = Boolean(oldMetadata || oldDefinitions);
  const hasFreshInstall = Boolean(freshMetadata || freshDefinitions);
  if (hasLegacyInstall && hasFreshInstall) throw Error('service_layout_conflict');
  // Keep a recognized old installation on its original metadata and manager IDs.
  if (hasLegacyInstall) return {...legacy, legacy: true,
    requireExplicitState: Boolean(oldDefinitions && !oldMetadata && !isLegacyDefaultState(platform, home, name))};
  if (hasFreshInstall) return {...fresh, legacy: false};
  if (isLegacyDefaultState(platform, home, name)) return {...legacy, legacy: true};
  return {...fresh, legacy: false};
}

function legacyDefaultState(platform, home, name) {
  return platform === 'darwin'
    ? join(home, 'Library', 'Application Support', 'Agent Watch', 'state', name)
    : join(home, '.local', 'state', 'agent-watch', name);
}

function isLegacyDefaultState(platform, home, name) {
  const state = legacyDefaultState(platform, home, name);
  const markerPath = join(state, 'watch-dev.json');
  if (!lstatSync(markerPath, {throwIfNoEntry: false})) return false;
  return openDevelopment(state).legacy === true;
}

async function waitLaunchdUnloaded(target, runCommand, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() <= deadline) {
    try { runCommand('launchctl', ['print', target]); }
    catch { return; }
    await new Promise(resolveTimer => setTimeout(resolveTimer, 100));
  }
  throw Error('service_stop_timeout');
}

async function bootoutLaunchd(target, runCommand) {
  runCommand('launchctl', ['bootout', target]);
  await waitLaunchdUnloaded(target, runCommand);
}

async function bootstrapLaunchd(item, env, data, runCommand) {
  const domain = userTarget(env);
  let lastError;
  for (let attempt = 0; attempt < 10; attempt++) {
    try {
      runCommand('launchctl', ['bootstrap', domain, item.path]);
      const output = runCommand('launchctl', ['print', `${domain}/${item.label}`]);
      if (!String(output).includes(data.cli) || !String(output).includes(data.state)) throw Error('service_definition_mismatch');
      return;
    } catch (error) {
      if (error.message === 'service_definition_mismatch') throw error;
      lastError = error;
      // launchd may finish unloading the old label shortly after bootout returns.
      try {
        const output = runCommand('launchctl', ['print', `${domain}/${item.label}`]);
        if (String(output).includes(data.cli) && String(output).includes(data.state)) return;
      } catch {}
      if (attempt < 9) await new Promise(resolveTimer => setTimeout(resolveTimer, 250));
    }
  }
  throw lastError ?? Error('service_start_failed');
}

async function stopExisting(paths, manager, env, runCommand, knownExists, metadataExists) {
  if (manager === 'systemd') {
    if (!metadataExists && !knownExists.some(Boolean)) return;
    runCommand('systemctl', ['--user', 'stop', ...paths.map(x => x.unit)]);
    return;
  }
  if (!metadataExists && !knownExists.some(Boolean)) return;
  const domain = userTarget(env);
  for (const [index, item] of paths.entries()) {
    if (!metadataExists && !knownExists[index]) continue;
    let loaded = false;
    try { runCommand('launchctl', ['print', `${domain}/${item.label}`]); loaded = true; }
    catch {}
    if (loaded) await bootoutLaunchd(`${domain}/${item.label}`, runCommand);
  }
}

function managerPid(manager, item, env, runCommand) {
  try {
    let output;
    if (manager === 'systemd') {
      output = runCommand('systemctl', ['--user', 'show', '--property', 'MainPID', '--value', item.unit]);
      const pid = Number(String(output).trim());
      return Number.isSafeInteger(pid) && pid > 0 ? pid : null;
    }
    output = runCommand('launchctl', ['print', `${userTarget(env)}/${item.label}`]);
    const match = String(output).match(/\bpid\s*=\s*(\d+)/);
    return match ? Number(match[1]) : null;
  } catch { return null; }
}

function healthRecord(data, runCommand) {
  let output;
  try {
    output = runCommand(data.node, [data.cli, 'health', data.state], {encoding: 'utf8'});
  } catch (error) { output = error.stdout; }
  try {
    const parsed = JSON.parse(String(output ?? ''));
    return parsed && typeof parsed.healthy === 'boolean' && parsed.pids ? parsed : null;
  } catch { return null; }
}

function statusSnapshot(data, defs, manager, env, runCommand) {
  const health = healthRecord(data, runCommand);
  const results = defs.map(item => {
    const pid = managerPid(manager, item, env, runCommand);
    const expected = health?.pids?.[item.verb === 'worker' ? 'worker' : 'receiver'];
    const healthyRole = health?.[item.verb === 'worker' ? 'worker' : 'receiver'] === true;
    const matches = healthyRole && Number.isSafeInteger(expected) && expected > 0 && pid === expected;
    return {process: item.verb, pid, heartbeat_pid: Number.isSafeInteger(expected) ? expected : null,
      active: pid !== null, healthy: Boolean(matches)};
  });
  return {processes: results, healthy: health?.healthy === true && results.every(item => item.healthy),
    ok: health?.healthy === true && results.length === 2 && results.every(item => item.healthy)};
}

function ensureState(state) {
  const selected = resolve(state);
  const existing = lstatSync(selected, {throwIfNoEntry: false});
  if (existing) {
    if (!existing.isDirectory() || existing.isSymbolicLink()) throw Error('invalid_development_directory');
    openDevelopment(selected);
    return selected;
  }
  mkdirSync(dirname(selected), {recursive: true, mode: 0o700});
  const staged = join(dirname(selected), `.agent-event-runtime-init-${randomUUID()}`);
  try {
    initDevelopment(staged);
    renameSync(staged, selected);
    return selected;
  } catch (error) {
    if (lstatSync(staged, {throwIfNoEntry: false})) rmSync(staged, {recursive: true, force: true});
    if (error.code === 'EEXIST' || error.code === 'ENOTEMPTY') {
      openDevelopment(selected);
      return selected;
    }
    throw error;
  }
}

function run(command, args, options = {}) {
  return execFileSync(command, args, {encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], timeout: 15_000, ...options});
}

function userTarget(env) {
  const uid = env.UID ?? String(process.getuid?.() ?? '');
  if (!/^\d+$/.test(uid)) throw Error('missing_user_id');
  return `gui/${uid}`;
}

async function waitHealthy(data, defs, manager, env, runCommand, timeoutMs, intervalMs) {
  const deadline = Date.now() + timeoutMs;
  do {
    if (statusSnapshot(data, defs, manager, env, runCommand).ok) return true;
    if (Date.now() >= deadline) return false;
    await new Promise(resolveTimer => setTimeout(resolveTimer, Math.min(intervalMs, deadline - Date.now())));
  } while (Date.now() <= deadline);
  return false;
}

export async function serviceManager(command, {name = 'default', state, platform = process.platform,
  home = homedir(), env = process.env, node = process.execPath, cli = resolve('bin/subscription.mjs'),
  runCommand = run, healthTimeoutMs = 30_000, healthPollMs = 500} = {}) {
  name = serviceName(name);
  const selectedPaths = selectPaths(platform, home, name);
  if (command === 'install') {
    const oldMetadata = managedMetadata(selectedPaths.metadata, name);
    const hadDefinitions = selectedPaths.definitions.map(item => preflightFile(item.path,
      text => text.includes(marker) || text.includes(legacyMarker)));
    if (oldMetadata && oldMetadata.manager !== selectedPaths.manager) throw Error('unsafe_service_definition');
    if (oldMetadata && state && resolve(state) !== oldMetadata.state) throw Error('service_state_conflict');
    if (!state && oldMetadata) state = oldMetadata.state;
    if (!state && selectedPaths.requireExplicitState) throw Error('state_required_for_legacy_install');
    if (!state) state = selectedPaths.legacy
      ? legacyDefaultState(platform, home, name)
      : platform === 'darwin'
        ? join(home, 'Library', 'Application Support', 'Agent Event Runtime', 'state', name)
        : join(home, '.local', 'state', 'agent-event-runtime', name);
    if (!state.startsWith('/')) throw Error('state_must_be_absolute');
    node = realpathSync(node);
    cli = realpathSync(cli);
    if (!existsSync(node) || !existsSync(cli)) throw Error('missing_runtime_path');
    safeDirectory(dirname(selectedPaths.metadata));
    for (const item of selectedPaths.definitions) safeDirectory(dirname(item.path));
    state = ensureState(state);
    const rendered = selectedPaths.definitions.map(item => definitionText(selectedPaths.manager, item, node, cli, state));
    // Ensure no live manager job can continue using a replaced definition.
    await stopExisting(selectedPaths.definitions, selectedPaths.manager, env, runCommand, hadDefinitions, Boolean(oldMetadata));
    for (const item of selectedPaths.definitions) {
      installFile(item.path, rendered.shift(), text => text.includes(marker) || text.includes(legacyMarker));
    }
    const metadata = {marker, name, state, node, cli, manager: selectedPaths.manager,
      ...(selectedPaths.legacy ? {legacyLayout: true} : {}),
      definitions: selectedPaths.definitions.map(x => ({path: x.path, unit: x.unit, label: x.label}))};
    installFile(selectedPaths.metadata, JSON.stringify(metadata) + '\n', text => {
      try { return [marker, legacyMarker].includes(JSON.parse(text).marker) && JSON.parse(text).name === name; } catch { return false; }
    });
    if (selectedPaths.manager === 'systemd') {
      runCommand('systemctl', ['--user', 'daemon-reload']);
      runCommand('systemctl', ['--user', 'enable', ...selectedPaths.definitions.map(x => x.unit)]);
      runCommand('systemctl', ['--user', 'start', ...selectedPaths.definitions.map(x => x.unit)]);
    } else {
      for (const item of selectedPaths.definitions) {
        await bootstrapLaunchd(item, env, {cli, state}, runCommand);
      }
    }
    const result = await waitHealthy({node, cli, state}, selectedPaths.definitions,
      selectedPaths.manager, env, runCommand, healthTimeoutMs, healthPollMs);
    const snapshot = statusSnapshot({node, cli, state}, selectedPaths.definitions, selectedPaths.manager, env, runCommand);
    return {installed: true, started: true, healthy: result, ok: result, name, state, ...snapshot};
  }
  const data = readMetadata(selectedPaths.metadata, name);
  if (data.manager !== selectedPaths.manager || data.definitions.length !== 2) throw Error('unsafe_service_definition');
  const defs = selectedPaths.definitions;
  if (command === 'mcp-config') {
    return {mcpServers: {'agent-event-runtime': {command: data.node, args: [data.cli, 'serve', data.state]}}};
  }
  if (command === 'uninstall') {
    const exists = defs.map(item => preflightFile(item.path, text => text.includes(marker) || text.includes(legacyMarker)));
    if (selectedPaths.manager === 'systemd') {
      runCommand('systemctl', ['--user', 'disable', ...defs.map(x => x.unit)]);
      runCommand('systemctl', ['--user', 'stop', ...defs.map(x => x.unit)]);
    } else {
      for (const item of defs) {
        const target = `${userTarget(env)}/${item.label}`;
        if (!exists[defs.indexOf(item)]) continue;
        try { runCommand('launchctl', ['print', target]); }
        catch { continue; }
        await bootoutLaunchd(target, runCommand);
      }
    }
    for (const item of defs) {
      const stat = lstatSync(item.path, {throwIfNoEntry: false});
      if (!stat) continue;
      const text = stat.isFile() && !stat.isSymbolicLink() && stat.nlink === 1 ? readFileSync(item.path, 'utf8') : '';
      if (!text.includes(marker) && !text.includes(legacyMarker)) {
        throw Error('service_definition_conflict');
      }
      unlinkSync(item.path);
    }
    unlinkSync(selectedPaths.metadata);
    if (selectedPaths.manager === 'systemd') runCommand('systemctl', ['--user', 'daemon-reload']);
    return {ok: true, name, state: data.state, uninstalled: true};
  }
  if (command === 'status') {
    return {name, state: data.state, ...statusSnapshot(data, defs, selectedPaths.manager, env, runCommand)};
  }
  if (!['start', 'stop', 'restart'].includes(command)) throw Error('usage');
  let failed = false;
  for (const item of defs) {
    try {
      if (selectedPaths.manager === 'systemd') {
        runCommand('systemctl', ['--user', command, item.unit]);
      } else {
        const target = `${userTarget(env)}/${item.label}`;
        if (command === 'start') {
          try { runCommand('launchctl', ['print', target]); runCommand('launchctl', ['kickstart', '-k', target]); }
          catch { runCommand('launchctl', ['bootstrap', userTarget(env), item.path]); }
        } else if (command === 'stop') {
          try { runCommand('launchctl', ['print', target]); }
          catch { continue; }
          await bootoutLaunchd(target, runCommand);
        } else {
          try { runCommand('launchctl', ['print', target]); runCommand('launchctl', ['kickstart', '-k', target]); }
          catch { runCommand('launchctl', ['bootstrap', userTarget(env), item.path]); }
        }
      }
    } catch { failed = true; }
  }
  return {ok: !failed, name, action: command,
    ...(command === 'stop' ? {willStartAtNextLogin: true} : {})};
}
