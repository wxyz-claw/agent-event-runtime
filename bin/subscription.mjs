#!/usr/bin/env node
import { setTimeout as delay } from 'node:timers/promises';

const RECEIPT_RETENTION_MS = 30 * 86_400_000;
const write = value => process.stdout.write(JSON.stringify(value) + '\n');

async function runReceiver(dev, signal, claimReceiver, adapter, roleState, onFault) {
  const {Inbox, createReceiver} = await import('../src/delivery.mjs');
  let registration;
  let inbox, server, refresh;
  try {
    registration = claimReceiver(dev);
    inbox = roleState?.inbox ?? new Inbox(dev.inboxDb);
    server = createReceiver({inbox, consumerId: dev.consumerId, keys: new Map([[dev.keyId, dev.key]])});
    await new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen({host: '127.0.0.1', port: 0, exclusive: true}, resolve);
    });
    registration.publish(server.address().port);
    write({state: 'listening'});
    // Refresh independently of workOnce: an operator handler may run for most
    // of its five-second registration lease.
    refresh = setInterval(() => {
      try { registration.refresh(); }
      catch { onFault?.('receiver_registration_lost'); }
    }, 1000);
    const handle = adapter?.handleInbox
      ? (event, context) => adapter.handleInbox(event, {...context, directory: dev.directory, state: roleState})
      : async () => {};
    let nextPrune = 0;
    while (!signal.aborted) {
      // Completed receipts older than 30 days are pruned once a minute, in bounded batches.
      if (Date.now() >= nextPrune) {
        inbox.prune(Date.now(), RECEIPT_RETENTION_MS);
        nextPrune = Date.now() + 60_000;
      }
      const item = await inbox.workOnce(handle, {consumerId: dev.consumerId});
      if (item?.state === 'done') {
        write({state: 'done', subscription_id: item.subscription_id, event_id: item.event_id, sequence: item.sequence});
      }
      if (!item) await delay(50, undefined, {signal});
    }
  } catch (error) {
    if (!signal.aborted || error.name !== 'AbortError') throw error;
  } finally {
    clearInterval(refresh);
    try {
      if (server?.listening) await new Promise(resolve => server.close(resolve));
      try { await roleState?.close?.(); }
      finally { if (!roleState?.inbox || !roleState.close) inbox?.close(); }
    } finally {
      registration?.close();
    }
  }
}

async function runProducer(command, dev, signal, adapter, roleState, ownership, onFault) {
  const [{SubscriptionStore}, {SubscriptionRuntime}, {serveStdio}] = await Promise.all([
    import('../src/store.mjs'), import('../src/runtime.mjs'), import('../src/mcp.mjs'),
  ]);
  let store = roleState?.store;
  let runtime;
  try {
    store ??= new SubscriptionStore(dev.runtimeDb);
    const sources = new Map(dev.sources);
    for (const [sourceId, reader] of adapter?.sources ?? []) {
      if (sources.has(sourceId)) throw Error('invalid_adapter');
      sources.set(sourceId, reader);
    }
    runtime = new SubscriptionRuntime({store, sources, routes: dev.routes});
    runtime.start({tickMs: 50});
    ownership?.ready?.();
    if (command === 'serve') {
      const interrupt = () => process.stdin.destroy();
      signal.addEventListener('abort', interrupt, {once: true});
      try {
        if (!signal.aborted) await serveStdio(runtime);
      } finally {
        signal.removeEventListener('abort', interrupt);
      }
    } else {
      write({state: 'running'});
      const collectorController = new AbortController();
      const collectorSignal = AbortSignal.any([signal, collectorController.signal]);
      const collector = adapter?.runWorker
        ? Promise.resolve().then(() => adapter.runWorker({runtime, signal: collectorSignal,
          directory: dev.directory, state: roleState})).then(() => {
          if (!collectorSignal.aborted) throw Error('adapter_worker_stopped');
        }, () => {
          if (!collectorSignal.aborted) throw Error('adapter_worker_failed');
        }) : null;
      try {
        const monitor = setInterval(() => {
          if (runtime.lastError) onFault?.('runtime_fault');
        }, 100);
        const wait = async () => { while (!collectorSignal.aborted) await delay(60000, undefined, {signal: collectorSignal}); };
        try {
          if (collector) await Promise.race([wait(), collector]);
          else await wait();
        } finally {
          clearInterval(monitor);
        }
      } finally {
        collectorController.abort();
        if (collector) await Promise.allSettled([collector]);
      }
    }
  } catch (error) {
    if (!signal.aborted) throw error;
  } finally {
    try { await runtime?.stop(); }
    finally {
      try { await roleState?.close?.(); }
      finally { if (!roleState?.store || !roleState.close) store?.close?.(); }
    }
  }
}

async function main() {
  const [command, directory, ...rest] = process.argv.slice(2);
  if (rest.length || !directory || !['init', 'health', 'serve', 'worker', 'receive'].includes(command)) {
    process.stderr.write('Usage: agent-subscription <init|health|receive|serve|worker> <development-directory>\n');
    return 2;
  }
  const [major, minor] = process.versions.node.split('.').map(Number);
  if (!((major === 22 && minor >= 13) || major === 24 || major === 26)) {
    process.stderr.write('Use Node 22.13+, 24.x or 26.x with built-in node:sqlite.\n');
    return 2;
  }
  const {initDevelopment, openDevelopment, claimReceiver} = await import('../src/config.mjs');
  if (command === 'init') {
    initDevelopment(directory);
    write({state: 'initialized'});
    return 0;
  }
  const dev = openDevelopment(directory);
  if (command === 'health') {
    const {deploymentHealth} = await import('../src/health.mjs');
    const health = deploymentHealth(dev);
    write(health);
    return health.healthy ? 0 : 1;
  }
  const control = new AbortController();
  const stop = () => control.abort();
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
  let ownership;
  let faulted = false;
  let faultCode;
  const reportFault = code => {
    faulted = true;
    faultCode = code;
    control.abort();
  };
  try {
    if (command === 'receive') {
      const {loadOperatorAdapter, openAdapterRole} = await import('../src/adapter.mjs');
      const adapter = await loadOperatorAdapter(dev.directory);
      const roleState = await openAdapterRole(adapter, 'receive', dev.directory);
      await runReceiver(dev, control.signal, claimReceiver, adapter, roleState,
        reportFault);
    } else {
      if (command === 'worker') {
        const {claimWorker} = await import('../src/health.mjs');
        ownership = claimWorker(dev, () => reportFault('worker_heartbeat_failed'));
      }
      const {loadOperatorAdapter, openAdapterRole} = await import('../src/adapter.mjs');
      const adapter = await loadOperatorAdapter(dev.directory);
      const roleState = await openAdapterRole(adapter, command, dev.directory);
      await runProducer(command, dev, control.signal, adapter, roleState, ownership,
        reportFault);
    }
    if (faultCode) process.stderr.write(faultCode + '\n');
    return faulted ? 1 : 0;
  } finally {
    ownership?.close();
    process.removeListener('SIGINT', stop);
    process.removeListener('SIGTERM', stop);
  }
}

try {
  process.exitCode = await main();
} catch (error) {
  const {setupFailure} = await import('../src/config.mjs');
  process.stderr.write(setupFailure(error) + '\n');
  process.exitCode = 1;
}
