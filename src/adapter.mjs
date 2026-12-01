import { readLocal } from './config.mjs';
import { isAbsolute, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const id = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const isRecord = value => value !== null && typeof value === 'object' && !Array.isArray(value);

/** Load an explicitly opted-in, operator-controlled module from a development state directory. */
export async function loadOperatorAdapter(directory) {
  const descriptorPath = resolve(directory, 'adapter.json');
  let descriptor;
  try {
    descriptor = JSON.parse(readLocal(descriptorPath, 4096).toString('utf8'));
  } catch (error) {
    if (error?.code === 'ENOENT') return null;
    throw Error('invalid_adapter');
  }
  if (!isRecord(descriptor) || Object.keys(descriptor).length !== 1 ||
      typeof descriptor.module !== 'string' || !isAbsolute(descriptor.module) ||
      resolve(descriptor.module) !== descriptor.module || descriptor.module.includes('\0')) {
    throw Error('invalid_adapter');
  }
  let module;
  try {
    module = await import(pathToFileURL(descriptor.module).href);
  } catch {
    throw Error('adapter_load_failed');
  }
  const sources = module.sources ?? new Map();
  if (!(sources instanceof Map)) throw Error('invalid_adapter');
  for (const [sourceId, reader] of sources) {
    if (typeof sourceId !== 'string' || !id.test(sourceId) || (reader !== null && typeof reader !== 'function')) {
      throw Error('invalid_adapter');
    }
  }
  for (const name of ['runWorker', 'handleInbox', 'openRole']) {
    if (module[name] !== undefined && typeof module[name] !== 'function') throw Error('invalid_adapter');
  }
  return {sources, runWorker: module.runWorker, handleInbox: module.handleInbox, openRole: module.openRole};
}

/** Open optional per-process operator state without exposing it to other roles. */
export async function openAdapterRole(adapter, role, directory) {
  if (!['worker', 'serve', 'receive'].includes(role)) throw Error('invalid_adapter');
  if (!adapter?.openRole) return null;
  let state;
  try { state = await adapter.openRole({role, directory}); }
  catch { throw Error('adapter_open_failed'); }
  if (state === undefined || state === null) return null;
  const resource = role === 'receive' ? 'inbox' : 'store';
  const otherResource = resource === 'inbox' ? 'store' : 'inbox';
  if (!isRecord(state) || Object.hasOwn(state, otherResource) ||
      (Object.hasOwn(state, resource) && (!state[resource] || typeof state[resource] !== 'object')) ||
      (state.close !== undefined && typeof state.close !== 'function')) {
    throw Error('invalid_adapter');
  }
  return state;
}
