# Operator adapters

A state directory opts into trusted local code by containing `adapter.json`:

```json
{"module":"/absolute/path/to/operator-adapter.mjs"}
```

The module path must be absolute. The module is imported as the operator running the CLI, so only point it at code controlled by that operator. The default installation has no plugin code or dependencies. Adapter errors are reported with static diagnostics; exception messages and module paths are not printed.

A module may export a `sources` Map. Keys are source IDs and values are source reader functions or `null` for a push source. Reader functions use the normal source contract: `({checkpoint, signal, now, mode}) => observation`. Poll readers are registered by both `serve` and `worker`. A push source is also registered by both, and its worker collector can call `runtime.ingest(sourceId, subscriptionId, observation)` for trusted occurrences. `serve` never starts a worker collector.

```js
export const sources = new Map([
  ['operator-feed', async ({mode}) => mode === 'emitted' ? ({
    version: 1, contract: 'source_emitted', coverage: 'complete', authority: 'authoritative',
    cursor: 'example-event', source_event_id: 'example-event', value: {status: 'ready'},
  }) : ({
    version: 1, contract: mode === 'until' ? 'durable_ready' : 'observe_change',
    coverage: 'complete', authority: 'authoritative', cursor: 'example-snapshot', value: {status: 'ready'},
  })],
  ['operator-push', null],
]);
```

An optional `runWorker({runtime, signal, directory, state})` export is worker-only. It can call `runtime.ingest('operator-push', subscriptionId, observation)` for a trusted push occurrence and should run until `signal` is aborted. If it resolves before shutdown or rejects, the worker exits with failure. The worker claims single-process ownership before importing the adapter. The runtime's sticky store error and worker heartbeat failure also stop the process with a failing exit status.

An optional `handleInbox(event, context)` export runs only in `receive`. Resolve successfully after the intended effect has completed; throw to use the inbox's normal retry and dead-letter behavior. The context contains `consumerId`, `attempt`, `signal`, `directory`, and `state`. Receiver registration refresh continues while the handler is running. Without this export, the receiver retains its existing no-op handler.

An optional `openRole({role, directory})` export runs once in each opted-in CLI process, where `role` is `worker`, `serve`, or `receive`. It may return a role-local object. Worker and serve may provide `{store, close}`; receive may provide `{inbox, close}`. The custom store or inbox replaces the built-in one for that process, and the wrapper calls `close()` exactly once during shutdown or startup failure. Other fields on the returned object are passed to `runWorker` or `handleInbox` as `state`. If a custom resource is supplied without `close`, the wrapper calls its own `close()` method. With no custom resource, the wrapper closes its built-in store or inbox.

The hook is trusted process-local integration code. It does not change the signed webhook wire format, event identity, or the separation between receiver acceptance and inbox processing. Use the normal runtime and inbox APIs to preserve persistence and retry semantics.
