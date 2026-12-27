# Source adapters

Register an adapter under a source ID in the operator's registry. Clients create subscriptions against that ID. Every adapter returns the v1 observation described in the [subscription contract](contract.md).

## Signed incoming webhooks

Use `createWebhookSource` from `agent-event-runtime/sources` or the package root when a trusted sender can sign the protocol below. One endpoint feeds one existing `subscribe_events` subscription. The server starts unbound and accepts IPv4 loopback traffic only. Importing the package, installing the service or creating a subscription never opens this endpoint.

Register a dedicated source ID with a null reader in both the MCP and worker source maps. Use a file-backed `SubscriptionStore` shared with the worker. Keep the same source registration across workers and restarts. The host owns the subscriber and endpoint selection. An operator can create the subscription through MCP or use the equivalent runtime method below.

```js
import { createWebhookSource } from 'agent-event-runtime/sources';

// The operator supplies runtime, inboundKey (an independent random Buffer)
// and port. The source map contains ['builds', null].
const {subscription_id} = await runtime.create('emitted', {
  source_id: 'builds', consumer_id: 'worker', request_id: 'build-feed-v1',
});
const server = createWebhookSource({
  runtime, sourceId: 'builds', subscriptionId: subscription_id,
  keyId: 'build-key-v1', key: inboundKey, requestsPerMinute: 60,
});
server.listen(port, '127.0.0.1');
```

A [worker adapter](adapters.md) can own this server for the lifetime of `runWorker`. Fail startup on a bind error and close the server before closing the store. Provision the exact subscription ID out of band. Verify it on restart and stop on an unexpected replacement. Never automatically bind a new subscription to a previous sender. Use an independent 32–256 byte key. To rotate, coordinate a stop and restart with a new key ID and key, then sign outstanding attempts again with their original event IDs and bytes. Keep the original store.

### Sender contract

Send `POST /events` with an explicit Content-Length of 1–65,536 bytes and one of each header below. Use the exact opaque bytes on every retry. The receiver does not decompress, parse JSON or interpret any payload field. Chunked transfer, content encoding and Expect negotiation are unsupported.

| Header | Meaning |
| --- | --- |
| `x-event-key-id` | Configured key ID |
| `x-event-id` | Stable occurrence ID, identical across delivery attempts |
| `x-event-timestamp` | Canonical decimal Unix milliseconds for this attempt |
| `x-event-signature` | Lowercase hexadecimal HMAC-SHA256 |

Key and event IDs start with an ASCII letter or digit and contain 1–128 ASCII letters, digits, dots, underscores, colons or hyphens. Use a unique occurrence ID even when two legitimate payloads have identical content. Compute the signature with the following bytes.

```js
import { createHmac } from 'node:crypto';

const timestamp = String(Date.now());
const prefix = ['agent-event-source-v1', sourceId, subscriptionId,
  keyId, eventId, timestamp, ''].join('\n');
const signature = createHmac('sha256', inboundKey)
  .update(prefix, 'utf8').update(rawBody).digest('hex');
```

The configured source and subscription are part of the signature. Attempts must be within five minutes of the receiver clock, both on arrival and when the database writer is available. Each server allows 60 attempts per rolling minute by default (1–600 configurable), including rejected signatures. The local rate counter resets on restart. Each server permits 16 concurrent connections, one request per socket, 4 KiB of headers and a five-second request budget. Apply independent limits to any upstream transport.

| HTTP outcome | Sender action |
| --- | --- |
| 202 | The occurrence, event and pending or held delivery committed together. |
| 200 | This exact ID and payload were already committed. Stop retrying. |
| 409 | The same ID has different bytes. Reconcile the conflict at the source. |
| 410 | The subscription ended, expired or disappeared. Check the binding. |
| 429, 503 or missing response | Retry with bounded backoff, the same event ID and body, and a fresh timestamp and signature. Keep unconfirmed deliveries durably at the sender. |
| Other 4xx | Correct the request, clock or signing configuration before retrying. |

A held outbound delivery can still be queued. A paused subscription, busy collector or full retained-event queue defers new input. Resume collection or settle and prune deliveries to make room. Signed retries match existing occurrence receipts even after event-history pruning. A finished subscription loses its receipts when it is pruned. The subscription UUID in the signature fences replacement subscriptions. Monitor disk use because active subscriptions retain a digest pair per unique occurrence for their lifetime.

A successful reply proves local acceptance only. The worker uses the existing [signed outbound webhook and inbox](contract.md#webhook-and-inbox) to deliver the event. Consumers receive the occurrence ID digest and `evidence.observation` with the raw SHA-256 digest, length and `history_complete: false`. The event omits the raw body and original occurrence ID. Arrange an independent authorized lookup if a consumer needs the original content.

### Connecting existing services

This protocol applies to senders that control their request signatures. For a service with its own signature scheme, first verify its documented signature over the original bytes, tenant and event scope, freshness, stable occurrence ID and retry guarantees in a trusted bridge. Only then sign this local envelope. A bridge must either wait for durable acceptance or durably queue the delivery itself before confirming to the provider. Never forward unsigned input automatically. No public endpoint, provider credentials or provider-specific verification are supplied.

This adapter uses the SQLite subscription API. The separate `agent-event-runtime/events-mcp` host needs a repeatable source with its own durable cursor. A wake signal alone cannot establish an individual webhook receipt.

Run `node --test test/webhook-source.test.mjs` to exercise the MCP call, synthetic loopback sender, SQLite restart and signed outbound inbox without an external service.

### Fixed journal for an independently checkpointed consumer

A host that projects occurrences into a separate consumer can opt in to
`openWebhookJournal`. It starts no listener until the host calls `listen()`.
It supports one fixed, bounded subscription. A consumer needs the exact
accepted input history even when its own cursor has not moved.

Use this mode only if the host has both of the following.

* An independent, durable and rollback-resistant latest record with atomic compare-and-set under an exclusive owner lease. Restoring a database and its latest reference from the same backup cannot detect a lost suffix.
* Fresh authority for that exact owner, principal, recipient and generation, plus the current digest of the independently protected consumer checkpoint and ACK state. Never substitute a configured principal name or the value read from the latest record for a live check.

**Enrollment.** Use one dedicated file-backed v5 store in an owner-only directory. Create one `emitted` subscription with `createConfigured`, a null source, no deadline and `delivery: {enabled:false}`. Keep revision 1. Close the store and stop all other writers. Only an empty, unscheduled, active subscription can enroll. Do not migrate an existing source history.

```js
import { openWebhookJournal, webhookJournalGenesis } from 'agent-event-runtime';

const fixed = {sourceId, consumerId, subscriptionId, capacity, keyId, key, binding};
// Provision exactly once under the independent owner's enrollment protocol.
const initial = {
  binding, fence, consumer, revision: 0,
  head: webhookJournalGenesis(fixed), pending: null,
};
// Only after provisioning. On a normal restart omit enroll and never reseed.
const journal = openWebhookJournal({
  path, ...fixed, witness, authorize, enroll: true,
});
const port = await journal.listen(); // ephemeral IPv4 loopback, POST /events
const page = journal.history({after_sequence: committedCursor, limit: 20});
journal.assertCurrent(page.proof); // recheck immediately before acting
// The host owns projection, durable receipt reconciliation and progress publication.
await journal.close();
```

`path` must be absolute. `capacity` is the number of accepted occurrences (1–9,999), excluding the reserved terminal slot. The fixed head binds capacity, source, subscription, revision, consumer, signing key fingerprint, key ID and `binding`. Use an opaque lowercase SHA-256 digest for `binding` over the independently verified issuer, tenant, scope, principal, key epoch, owner, exact recipient, generation and configuration revision. Verify the same boundaries when authenticating a provider. Neither a shared secret nor this local protocol establishes a provider's subject. The signing format, request limits, `requestsPerMinute` and optional millisecond `now` clock match the ordinary incoming webhook.

**Host interface.** All callbacks must be synchronous, bounded and non-reentrant. They must throw on uncertainty. The package does not supply a witness or a provider login.

* `authorize()` returns exactly `{binding, fence, consumer}` from current independent checks. The latter two are lowercase SHA-256 digests of the live exclusive writer lease and the current sealed consumer state. Fence changes require closing and reopening the journal under the new owner.
* `witness.read()` returns the latest record shaped like `initial` above. A head contains `{sequence, digest}` over the ordered event prefix. The host must verify the record and its freshness on every read.
* `witness.compareAndSet(expected, next)` verifies current authority and ownership, compares the entire record including revision, writes the replacement durably and returns exactly `true` on success. The journal rereads the result. Every change advances the revision. A lease handover must retain the exact head and any pending transition. The host must also fence consumer progress updates against this same record, preserve the input head and block projection while an append is pending.

**Recovery.** A fresh append first records its proposed next head as pending while the SQLite write transaction is open. Once SQLite commits, a second compare-and-set publishes the head and clears pending before a 202 response. A 200 duplicate requires the current proof too. If the outcome is uncertain, close and reopen under exclusive authority. With a pending record, recovery checks the entire committed prefix and accepts only that exact prefix or that prefix plus the exact prepared event. No larger suffix, equal-length fork or missing committed input may be adopted. All other disagreements require independent reconciliation. Never derive the expected head from the file being recovered.

Before making an effect, verify the page proof again under the lease. It becomes stale on any change of owner, consumer seal, revision or journal head. A proof check alone does not make an external effect atomic. Persist idempotent receipts and verify current authority through the host's actual commit. Missing consumer evidence requires a hold.

**Limits and rollback.** Full queues return 503 for new IDs. Matching duplicates remain 200 and conflicts 409. This mode has no prune, direct delivery, configuration edit or automatic rollover. Removing a prefix without an independently retained deduplication record and a verified consumer boundary could lose accepted work or reaccept old IDs. Stop at capacity. Keep the complete log and the latest independent record. A version without journal support must leave this source off. Stop the writer and retain current progress across rollback. An earlier compatible release is required to resume. Ordinary v5 stores and the regular webhook keep their existing behavior.

Run `node --test test/webhook-journal.test.mjs` for the isolated loopback, restart and interruption cases. The fixtures model a trusted witness. They do not qualify a particular host's persistence, identity provider or consumer.

## Generated fixture

`syntheticSource(frames)` returns one frame per committed collection attempt. After the final frame, it repeats that frame. Reopening a subscription resumes from its durable `checkpoint.reads`. This allows a fixture to recover from a failed read while the runtime preserves its last reliable snapshot.

```js
const sample = syntheticSource([
  {value: {phase: 'waiting'}},
  {coverage: 'failed', code: 'source_timeout'},
  {value: {phase: 'ready'}},
]);
```

Each frame can specify `coverage`, `authority` and an allowlisted diagnostic `code`. Emission fixtures supply an explicit `source_event_id`. Repeating an emission retains its identity. The adapter accepts 1–256 frames and up to 1 MiB of normalized fixture data.

## JSON file

`jsonSource(absolutePath, {timeoutMs})` reads one operator-selected regular UTF-8 JSON file. A document can contain any supported JSON value, including a scalar or null. Fields such as `authority` inside the document remain ordinary data. The evidence contains the byte count and SHA-256 of the file.

The raw input limit is 64 KiB. The SDK also enforces normalized size, depth and value-count bounds. The adapter rejects file links and directory links below the selected filesystem or system temporary root. A missing file, malformed document or file that changes size or metadata during the read produces an inconclusive observation. Writers can replace the fixture atomically by renaming a completed sibling file over it. The default read budget is two seconds.

## changedetection.io

`changedetectionSource({baseUrl, watchId, apiKey, maxAgeMs, timeoutMs})` samples a configured `text_json_diff` watch. Supply its UUID and the literal origin `http://127.0.0.1:<port>`. The optional API key travels in `x-api-key`. Feed the bridge an isolated fixture instance. Its requests use direct loopback GETs and never request a recheck or change an upstream setting.

For `subscribe_ready`, select `/text` and use `contains` or `equals` on the latest **retained text snapshot**. A single retained snapshot can have `last_changed = 0`. The bridge obtains its timestamp from the history index, validates both its age and the last check's age, and compares health and index information before and after the snapshot read. The default maximum age is five minutes. Paused watches, failed upstream checks, stale snapshots, mismatched indexes and missing coverage yield `UNKNOWN`. A later healthy read can recover. More recent upstream checks alone do not refresh an older retained snapshot. [Watch API](https://changedetection.io/docs/api_v1/index.html) · [Upstream watch model](https://github.com/dgtlmoon/changedetection.io/blob/master/changedetectionio/model/Watch.py)

| GET path below `/api/v1/watch/{uuid}` | Use |
| --- | --- |
| Base path | Check watch identity, processor, health, last check and retained index metadata. |
| `/history` | Inspect available timestamp keys. The bridge ignores returned filesystem paths. |
| `/history/latest` | Read the current retained text for `subscribe_ready`. |
| `/history/{timestamp}` | Read the pinned point for `subscribe_changes`. |
| `/difference/{from}/{to}?format=text` | Hash a supplementary diff when both observed timestamps remain available. |

The adapter caps metadata and index responses at 128 KiB, retained keys at 1,024 and snapshot/diff bodies at 64 KiB. Responses must match the expected media type. An escaped JSON representation can exceed the SDK's limit even when its original text fits. The read budget covers the whole sample. A supplementary diff gets up to one quarter of that budget, capped at 250 ms.

Snapshot evidence records the raw byte digest and length, retained count and `history_complete: false`. A successful upstream diff adds its digest and length. Pruned history or an unavailable diff produces `history_gap` while a verified current snapshot can still establish a change from the runtime's own baseline. A regressed timestamp keeps the old checkpoint and yields `UNKNOWN`. The bridge cannot count every intervening change or infer the state of a page between snapshots. [Upstream snapshot and diff handlers](https://github.com/dgtlmoon/changedetection.io/blob/master/changedetectionio/api/Watch.py)

## Verification

Run `node --test test/sources.test.mjs` from the repository root. The tests generate synthetic observations, temporary files and a loopback HTTP fixture with an ephemeral port and key. They exercise the v1 API paths, request authentication, text and JSON media types, coverage changes, stale data, retention, bounded responses and timeout handling.

### Optional pinned-release check

The installed changedetection.io 0.70.4 release was verified on Python 3.14.6. Its watch model wrote two generated snapshots into a temporary directory. Flask's in-process client exercised the release's authenticated GET handlers. Metadata and retained history returned `200 application/json`. The timestamped snapshots, latest snapshot and timestamp-pair diff returned `200 text/plain`. An absent API key returned `403 application/json`, and unavailable snapshot and diff timestamps returned `404 application/json`. [PyPI release](https://pypi.org/project/changedetection.io/0.70.4/) · [Pinned handler implementation](https://github.com/dgtlmoon/changedetection.io/blob/3316f256acc5bc01708c85da83b3ee7347c503d8/changedetectionio/api/Watch.py)

The harness checks all metadata used for health and freshness and checks the retained timestamp keys. A second process replays the captured response bodies and media types over loopback through the JavaScript bridge. The fixture's predicate changes from `FALSE` to `TRUE`, and the returned digest and byte count match the upstream text diff. The Flask phase blocks socket creation and subprocesses. urllib3's optional IPv6 probe was blocked at import before any socket opened. The upstream service, fetch scheduler and notification dispatcher are outside this check.

From the repository root, use a disposable environment with an installed Python 3.14 and uv. The following commands install the verification-only wheels and keep generated captures in the temporary directory.

```sh
release_dir=$(mktemp -d)
uv venv --python 3.14 "$release_dir/venv"
release_python="$release_dir/venv/bin/python"
uv pip install --python "$release_python" --only-binary :all: --no-deps changedetection.io==0.70.4
uv pip install --python "$release_python" --only-binary :all: \
  Flask==3.1.3 Flask-RESTful==0.3.10 Flask-Babel==4.0.0 Werkzeug==3.1.9 \
  apprise==2.2.0 brotli==1.2.1 diff-match-patch==20241021 loguru==0.8.0 \
  orjson==3.13.0 panzi-json-logic==1.0.1 pluggy==1.7.0 pydantic==2.14.4 \
  pyyaml==6.0.3 urllib3==2.8.0 validators==0.36.0 websockets==17.4
env -i PATH=/usr/bin:/bin TMPDIR="$release_dir" "$release_python" -I -B \
  scripts/check-changedetection-release.py > "$release_dir/capture.json"
node scripts/check-changedetection-replay.mjs "$release_dir/capture.json"
```
