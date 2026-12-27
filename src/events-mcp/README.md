# Events MCP

Embed an MCP Events endpoint in a Node.js host. The host supplies trusted source code, authorization, scopes, an owner and a private state directory. The engine owns finite subscriptions, durable checkpoints, a signed webhook outbox and retry scheduling. Importing the module starts no work.

## Try the complete flow

Use Node.js 24 on a POSIX host. There are no third-party dependencies.

```sh
node demo.mjs
node --test test/*.test.mjs
```

The [offline example](demo.mjs) uses an in-memory receiver and disposable state. It lists events, subscribes, commits a quiet baseline and restarts. One change wakes the engine. The receiver checks the signature, the sender retains one ACK, and the consumer claims, completes and reads back a classification. Repeating the wake creates no duplicate.

## Choose an observation

Supply `observationSource({id, scopeKey, scopes, pollMs, contract, authorize, read, predicate})`. The source ID and scope key must be simple lowercase identifiers. Use one to fifty explicit scope IDs. Poll intervals start at 60 seconds. The engine calls `authorize(scope, {signal})` before reading. Throw an `EventError` with code `-32012` only for actual loss of access. Temporary failures remain retryable. A callback renewal alone grants no source access.

The host implements `read(scope, {checkpoint, signal, now, subscriptionId})`. The checkpoint is the last committed opaque cursor or null. A reader must be repeatable until commit. Return a version 1 observation with the configured contract, coverage, authority, optional opaque cursor and value. For example, a build reader might return the following object.

```js
({version:1, contract:'observe_change', coverage:'complete',
  authority:'authoritative', cursor:'build-7', value:{phase:'ready'}})
```

| Contract | First reliable observation | Later observations |
| --- | --- | --- |
| `durable_ready` | Evaluate a JSON Pointer predicate such as `{path:'/phase', equals:'ready'}`. Emit immediately on TRUE. | Emit on the first TRUE and skip further reads for that enrollment. |
| `observe_change` | Store a quiet version digest. | Emit a modification for each distinct observed value. |
| `source_emitted` | Supply a stable `source_event_id`. Emit the first occurrence. | Suppress matching replays. A conflicting value for the same identity keeps the old cursor. |

Only complete, authoritative observations advance a checkpoint. A temporary reader failure, incomplete coverage or unknown predicate uses the short retry schedule. A trusted `SourceDeferredError` leaves progress and retry counters untouched. The default engine profile includes the bridge's retry policy. For a custom profile use `createCatalog([source])` or include `...source.failures` alongside any additional `failureLane` entries in the declaration's `failures` array. The observation bridge tracks outcomes per subscription. A failed subscription keeps its cursor while healthy peers in the same scope continue. In a multi-subscription scan, a read can use at most two thirds of the scan deadline. When time runs short, the bridge defers unread subscriptions and starts the next scan with the first deferred peer. Readers must honor cancellation and release their resources. Other source adapters retain atomic scope-wide snapshots. Invalid, partial, failed, advisory or indeterminate input preserves prior progress. Use `previewObservation(sample, {contract, predicate})` to evaluate a sample without invoking a reader or mutating state. The bridge keeps digests and opaque cursors. Choose cursors that contain no credentials or content. Lower-level sources implement `authorize` and `snapshot` directly and own their checkpoint formats.

## Run a host

Import the functions from [index.mjs](index.mjs). Use `dispatcher(engine, {sourceTools})` and `serveStdio({dispatch})` to attach a trusted MCP client. This endpoint implements the Events dialect with protocol metadata version `2026-07-28`, `server/discover`, `events/list`, `events/subscribe`, `events/unsubscribe`, and `tools/list` and `tools/call`. The default dispatcher exposes only inert status until a host supplies an engine. Never accept reader paths, code, transport overrides or grants from a request.

For an operator retry, a receipt with state `failed` and reason `source_retry_partial_commit` means some independent subscriptions saved progress while others did not. Keep the progressed state and check each subscription before taking further action. Reusing the same request returns the existing receipt.

The owner schedules `engine.tick()` and controls shutdown. A trusted upstream change signal can call `engine.wakeSource(id, scope)` ahead of the next poll. Keep upstream work pending on a busy or deferred result. A committed scan describes observed coverage only. Subscription expiry, backoff, authorization, cancellation, bounds and exclusive writer ownership still apply. Pause the engine and close its store before reopening the same state. Keep the latest committed state during application rollback.

Delivery uses a verified HTTPS destination, Standard Webhooks signatures and a stable event ID. A receiver must persist and deduplicate by ID and payload before replying with a 2xx. Lost replies can cause a repeated POST. Key renewal at the same verified URL preserves positive ACKs. A 429 or 503 can extend backoff up to one hour. The operator can inspect `engine.deadLetters()` and call `engine.redriveDelivery(handle)` for one still-dead event under the same generation and configuration revision. Neither operation is exposed to MCP callers by default.

A retained ACK shows transport acceptance. The optional disposition ledger separately records a consumer's intent and its reported result. Never automatically repeat an ambiguous external effect. Receipt retention is bounded to 24 hours and 1,000 entries. The store has limits of 50 subscriptions, 2,000 records per subscription, 20,000 records overall, 1,000 pending deliveries and 8 MiB of state. Monitor capacity and source-specific coverage. A full occurrence ledger blocks new records for that subscription and retains replay protection. An occurrence conflict or a full ledger pauses ingestion. Previously committed outbox items remain eligible for retries after authorization succeeds. Global pending, record and state limits still apply to the whole transaction. A source that needs longer history should implement an acknowledged retention window and its own continuity proof.

## Drain a full outbox safely

A trusted low-level source can opt in to progress under queue pressure. Only use this contract if the reader can establish the same principal on live authorization, the previous committed checkpoint and the new observation. The host must keep checking the underlying authorization and read continuity as usual.

* Return `{pendingBinding}` from `authorize(scope, {signal})` after verifying live access. Use a lowercase 64-character digest such as `canonicalDigest(['scope-v1', sourceId, scope, authenticatedPrincipalId])`. Include tenant and access boundaries where applicable.
* Supply a pure synchronous `pendingBinding(scope, checkpoint)` that validates the checkpoint contract and scope and returns the corresponding digest from the **observed** principal. Return null when unknown. Never derive it from the current login alone or echo a prior digest into an unverified observation. Keep credentials and raw identity out of the checkpoint.
* Enable this only with trustworthy existing checkpoints or a reviewed migration. All normal checkpoint commits and deliveries then require a matching live decision. A failed check, a different principal or a quiesced scan cannot grant new delivery authority. Resolve mismatches explicitly. Do not reset the cursor or remove the hook to force progress.

If projected pending deliveries exceed 1,000, the complete observation rolls back. The engine persists a coverage gap and leaves the upstream wake deferred. For successfully read, matching subscriptions it can retry **previously committed** items within the usual shared 20-attempt budget, rotating peers. Within the same source, equally due pressured scopes also rotate on ordinary sweeps. Earlier retry deadlines still take priority. No permit survives restart. A later authorized scan retries the batch, normally after a minute while local work can progress. A batch that cannot fit an empty queue requires smaller complete observations. Dead letters still take capacity and need operator attention. Use normal ticks to drain before quiescing a bound source.

This opt-in adds no persisted runtime fields. Keep the latest state and receipts when rolling back. Previous engines do not enforce this hook. Only roll back with independently equivalent source identity checks and after stopping the writer. Otherwise keep delivery paused.

The observation SDK and HTTP retry parsing use the Agent Event Runtime MIT license. This package keeps the Events wire format, subscription identities and file store. Treat the separate subscription SDK's event envelope and SQLite format as distinct protocols.
