# Subscription contract

The event envelope and delivery signature use v2. Source observations and configuration remain v1: their mode values are `until`, `changes` and `emitted`. The runtime connects a source, a persistent subscription and a push consumer. Collection can poll a source or drain events supplied by an upstream system. A running worker schedules collection and webhook delivery without requiring a consumer to poll.

## Source SDK

Register a trusted source under an opaque `source_id`. Its async function receives `{checkpoint, signal, now, mode}`. Time is Unix milliseconds. The checkpoint includes the number of committed reads, `reads`, the last accepted source `cursor` or null, and the last reliable snapshot `value` when available. A source can honor the abort signal. It returns one versioned observation per call.

```json
{"version":1,"contract":"durable_ready","coverage":"complete","authority":"authoritative","cursor":"1","value":{"phase":"ready"}}
```

| Contract | Mode | Meaning |
| --- | --- | --- |
| `durable_ready` | `until` | Evaluate the first reliable snapshot, even if the condition already holds. The first match ends the subscription with a `ready` event. |
| `observe_change` | `changes` | Baseline the first reliable snapshot silently. Emit `changed` for distinct later reliable snapshots, with bounded differences. |
| `source_emitted` | `emitted` | The source reports a discrete occurrence with a stable `source_event_id`. Deliver the first observed occurrence and deduplicate replays for this subscription. |

Coverage is `complete`, `partial` or `failed` for the specific observation. Authority is `authoritative` or `advisory`. Partial, failed, advisory, timed-out and invalid observations yield `UNKNOWN` and preserve the last reliable snapshot and resume cursor. They can recover on a subsequent collection. Complete snapshot coverage applies to a point in time. History completeness requires a separate source guarantee. Polling can miss intermediate states.

A predicate has exactly one JSON Pointer `path` (empty selects the document) and one of `equals` (JSON) or `contains` (string). Missing paths and inapplicable operand types yield `UNKNOWN`. A known comparison can yield `FALSE`. An `until` subscription ends on `TRUE`, explicit cancellation or its absolute deadline. The deadline has its own event kind. Status distinguishes collection health, observed truth, the subscription lifecycle and delivery.

## Control interface

Use the MCP stdio tools or the equivalent JavaScript runtime methods. Create calls take `source_id`, `consumer_id` and `request_id`. The `subscribe_ready` tool also requires `predicate`. Optional `deadline_ms` is an absolute Unix timestamp and `interval_ms` is the collection interval. Source addresses, file paths and webhook keys are operator configuration. Each subscription has one source and one consumer.

| Tool | JavaScript call |
| --- | --- |
| `subscribe_ready` | `await runtime.create('until', args)` |
| `subscribe_changes` | `await runtime.create('changes', args)` |
| `subscribe_events` | `await runtime.create('emitted', args)` |
| `create_subscription` | `await runtime.createConfigured(config, request_id)` |
| `preview_subscription` | `await runtime.preview(config, subscription_id?)` |
| `list_subscriptions` | `runtime.list({after, limit, state})` |
| `pause_subscription` | `runtime.pause(subscription_id, expected_revision)` |
| `resume_subscription` | `runtime.resume(subscription_id, expected_revision)` |
| `update_subscription` | `runtime.update(subscription_id, expected_revision, patch)` |
| `check_now` | `await runtime.checkNow(subscription_id, expected_revision, operation_seq)` |
| `get_subscription` | `runtime.get(subscription_id)` |
| `cancel_subscription` | `runtime.cancel(subscription_id)` |
| `read_events` | `runtime.history(subscription_id, {after_sequence, limit})` |
| `redrive_delivery` | `runtime.redrive(subscription_id, {event_id})` |

```json
{"source_id":"sample","consumer_id":"worker","request_id":"first-run","predicate":{"path":"/phase","equals":"ready"}}
```

The result includes `subscription_id`, `state`, `sequence` and `truth`. Subscription states are `active`, `paused`, `ready`, `canceled`, `deadline` and `error`. Request identity is scoped to the consumer. Repeating an identical create returns the original subscription. Reusing that request identity with different semantics is a conflict. The stable consumer ID identifies a logical inbox across transport retries or changes in webhook configuration. Route and signing-key changes preserve the subscription, baseline, event IDs and checkpoints.

The configuration SDK accepts v1 configs and patches and computes stable redacted summaries. Import `normalizeConfig`, `normalizePatch` and `configSummary` from `agent-event-runtime/configuration`. A subscription has a separate positive `revision`. A meaningful edit or lifecycle transition increments it. Ordinary collection, collection retries and delivery leave the revision stable. A repeated create matches the original creation configuration even after edits. [Control semantics and examples](controls.md)

IDs supplied by a control client use 1–128 ASCII letters, digits, dots, underscores or hyphens, starting with an alphanumeric character. The default interval is 1,000 ms and the supported interval range is 20 ms through 24 hours. Creation attempts the initial read immediately. If the source or a collection slot is busy, `subscribe_ready` can return `state: active` and `truth: UNKNOWN` before the first check. The scheduler picks up the due subscription when capacity becomes available. A deadline which has already passed ends the subscription before another source read.

Register a `Map` of source IDs and a separate `Map` of consumer routes when constructing `new SubscriptionRuntime({store,sources,routes})`. For an event-driven source, register a null reader, create an emitted subscription, and pass each occurrence to `runtime.ingest(sourceId, subscriptionId, observation)` from trusted adapter code. A polled occurrence reader can return a new continuation cursor for a previously seen matching occurrence. Conflicting content for an existing source occurrence yields `UNKNOWN` and preserves the checkpoint. Incoming source values have data authority only. Routing, code execution and handler configuration belong to the host.

Secondary history accepts an exclusive `after_sequence` (default 0) and `limit` (default 20, range 1–50). It returns `{events,next_sequence,has_more,pruned_through}` in per-subscription order. Pages also have a 64 KiB size budget. Continue from the last returned sequence. Reading history leaves sender delivery state and receiver work state untouched. This stdio interface negotiates protocol revisions 2025-11-25 and 2025-06-18. [MCP stdio specification](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports) · [MCP tools specification](https://modelcontextprotocol.io/specification/2025-11-25/server/tools)

## Status glossary

| Term | Where it appears | What happened |
| --- | --- | --- |
| `accepted` | Sender delivery status | The receiver acknowledged a signed event after recording the inbox receipt and queuing its job, or recognized a matching duplicate. Processing can still be pending. |
| `done` | Inbox job status | The handler returned successfully, or an operator explicitly skipped a dead job. A skipped job carries `operator_skipped`. External effects need their own confirmation. |
| `completed` | `check_now` operation status | One requested collection attempt finished. Inspect its truth and coverage for the result. The subscription and its deliveries have separate states. |

## Events and persistence

The producer uses SQLite schema v5. Opening a v1 through v4 producer database upgrades it transactionally to v5. Databases predating subscription controls gain revision 1 and enabled delivery for existing subscriptions. The v5 upgrade adds retention bookkeeping and starts the retention clock for previously settled events and finished subscriptions at upgrade time. Existing creation identities, checkpoints, event bytes, and delivery deadlines carry forward. A v5 database opens directly under the renamed runtime. Use separate development stores when testing different runtime versions side by side.

Explicit enrollment of a new, empty, delivery-disabled v5 subscription as a [fixed webhook journal](sources.md#fixed-journal-for-an-independently-checkpointed-consumer) changes only that dedicated file to application ID `0x41574a31`, version 1. Ordinary and older subscription stores refuse that file. Enrollment is one-way. The host must keep the journal and its independent latest reference across rollback. The ordinary v5 migration, retry and retention rules below apply to ordinary subscription stores.

The runtime assigns a stable subscription ID and a per-subscription sequence starting at 1. Within one SQLite transaction it commits the accepted checkpoint, immutable event bytes and the pending delivery row. A new v2 event carries exactly `version`, `event_id`, `subscription_id`, `sequence`, `kind`, `observed_at`, `evidence` and `digest`. Kinds are `ready`, `changed`, `emitted`, `deadline`, `canceled` and `error`.

The digest is lowercase SHA-256 of UTF-8 canonical JSON for the other seven fields. The canonical encoder accepts finite JSON values, emits compact ECMAScript JSON scalars, preserves array order and sorts object keys by UTF-16 code-unit order. New subscription events use v2; existing v1 events retain their original body bytes, `watch_id` field and digest and remain valid for delivery. Retry sends the original body bytes. Evidence carries digests and bounded structural changes. Raw snapshots, endpoint addresses, authentication material and source exception strings stay out of event diagnostics.

For a cross-language vector, sealing `{"version":2,"event_id":"e","subscription_id":"w","sequence":1,"kind":"ready","observed_at":123,"evidence":{}}` yields digest `47121bcf3c0dabfeab33940daa031597ff1ccf04559f0958709dc5a0cd137c72`. Validate the envelope with `validateEvent` from `agent-event-runtime/sdk`.

The runtime uses `{path_digest,op}` in change evidence. A path digest is the digest of the JSON Pointer string. Operators using the SDK directly may expose exact known paths through `diffEvidence(before,after,{publicPaths})`. The summary holds up to 32 changes and 12 KiB of encoded entries. Snapshot values are limited to 64 KiB, 32 levels and 8,192 nodes. Envelopes are limited to 32 KiB.

## Webhook and inbox

The configured loopback callback receives `POST /inbox`. The sender emits these headers.

| Header | Value |
| --- | --- |
| `content-type` | `application/json` |
| `x-subscription-consumer` | Stable consumer ID |
| `x-subscription-key-id` | Operator-assigned lookup ID |
| `x-subscription-timestamp` | Attempt time as decimal Unix milliseconds |
| `x-subscription-signature` | Lowercase hex HMAC-SHA256 |

For new v2 events, sign the UTF-8 bytes of `agent-event-webhook-v2\n<consumer>\n<keyId>\n<unixMs>\n` followed by the exact request body. The receiver also accepts the existing v1 `x-watch-consumer`, `x-watch-key-id`, `x-watch-timestamp` and `x-watch-signature` headers with the `agent-watch-webhook-v1` signed prefix for immutable v1 event bodies. Keys are generated independently for the configured receiver. Receiver authentication includes a freshness check and a constant-time signature comparison.

A 2xx response acknowledges durable receiver acceptance. A lost response causes redelivery with the same event ID and digest. The receiver deduplicates on `(consumer_id,event_id)` and checks the immutable digest. The sender persists attempts, backoff, leases and terminal delivery failures. The worker processes accepted events separately in per-subscription sequence order. A failure on one subscription leaves other subscriptions eligible.

The receiver returns 202 for newly committed work, 200 for a matching duplicate and 409 for a conflicting ID, digest or sequence. It accepts a unique key ID header and signatures up to five minutes from its clock by default. To rotate keys, install the new receiver key, change the sender's route for the same consumer and retain the original inbox across callback changes. The consumer may accept both key IDs during the transition. A new, empty logical inbox needs its own consumer and subscription.

Default sender retry policy is six attempts with exponential backoff from 250 ms to 60 seconds. The first sending attempt records the route's attempt and delay policy for the event. Restarts preserve that policy and its due time. For HTTP 429 or 503, a valid `Retry-After` in seconds or an HTTP date can increase the delay up to the configured ceiling. Invalid hints use the normal backoff. The optional `SubscriptionStore` setting `retryJitterMs` accepts 0–60,000 ms and defaults to zero. On each retry it adds a reproducible offset between zero and that setting to the exponential delay, then applies the server hint as a floor and the configured ceiling. The offset is derived from the immutable event ID and attempt number. The first claim persists the jitter setting alongside the retry policy. `get_subscription` exposes queue counts, the head event, attempt count, next retry, lease and first dead letter. An exhausted predecessor blocks delivery of later events on that subscription until it is redriven.

## Dead letters and retention

`redrive_delivery({subscription_id,event_id})`, or `runtime.redrive(subscriptionId,{event_id})`, returns one dead delivery to the queue with a fresh attempt budget under the current retry policy. Omit `event_id` to requeue every dead delivery on the subscription. The result is `{redriven,status}`. A named event that is not dead returns `not_dead_letter`. Redriven events keep their event ID, digest, bytes and sequence order, so a receiver that already committed one answers with a duplicate. The sender never skips an undelivered event, because the receiver processes each subscription in sequence.

The receiver has its own recovery. `inbox.deadLetters(consumerId)` lists dead jobs by subscription and sequence. `inbox.redrive(consumerId,eventId,{action})` either retries a dead job with a fresh attempt budget (`retry`, the default) or records it as done without running the handler (`skip`) so that later events on its subscription can run. A skipped job keeps its receipt and code `operator_skipped`.

The runtime prunes settled history. Every `pruneIntervalMs` (default 60,000) the worker removes, in bounded batches, events whose delivery was accepted more than `retentionMs` ago (default seven days). It also removes a finished subscription, with its configuration, deduplication records and events, once it ended more than `retentionMs` ago and every one of its deliveries was accepted. Pending, running, paused and dead deliveries are never removed. Removing a finished subscription releases its request identity, so repeating that create starts a new subscription. Set `retentionMs: null` to keep everything. `runtime.prune()` runs one pass on demand.

Status reports `retained_events` and `pruned_through`, the highest removed sequence. History pages also report `pruned_through`. A reader whose `after_sequence` is below it has missed removed events and should rely on pushed delivery or its own records for that range. Deduplication of `emitted` source occurrences keeps working for an active subscription after its events are pruned.

`inbox.prune(now,retentionMs)` removes completed receipts older than the retention period, except the newest completed receipt of each subscription. A resend of a pruned event therefore still returns 200 as a duplicate. The `agent-subscription receive` command prunes receipts older than 30 days once a minute. Receipt retention needs no agreed replay horizon with the sender. The sender sends an event only after every earlier event on its subscription was accepted, so the newest receipt of a subscription is never pruned, and any event the sender can still resend or redrive is either that receipt or below a completed retained one.

HTTP 410 from the current destination pauses outstanding and future delivery to that consumer. Status exposes `delivery_paused` and a `paused` head with code `endpoint_gone`. The pause survives process restarts. Repair the registered route or, after repairing the same destination, call the operator SDK method `runtime.resumeDelivery(consumerId)`. Changed callback or signing configuration fences old attempts, clears the pause and gives pending events the new destination's attempt budget. A late 410 or 2xx from the retired destination cannot decide the new destination's state. Every worker for a consumer should resolve its current route from the same operator configuration. In-flight requests, retries, pauses and key changes preserve observation checkpoints and immutable event bytes.

Defaults bound a store to 512 subscriptions and 1,024 retained events per subscription, including a reserved terminal slot. Retention frees both limits as deliveries settle, so a long-lived subscription runs indefinitely while its consumer keeps up. A subscription whose undelivered backlog reaches the limit still ends with `error` and code `capacity`. The inbox retains up to 10,000 receipts and recognizes matching duplicates even at capacity. A fresh event at capacity receives 503. Completed jobs retain their deduplication receipts until receipt retention removes them. An inbox worker defaults to five attempts and a 30-second lease. A handler receives the event and `{consumerId,attempt,signal}`.

## Integration gates

Source conformance covers version, authority, coverage, cursor, stable occurrence identity and bounded evidence. Runtime conformance exercises initially ready, initially false, unknown, partial collection, restarts, cancel, deadline, atomic rollback and retry. Delivery conformance exercises lost acknowledgement, deduplication, key changes and durable asynchronous work. A work ledger records the implemented gates and remaining coverage.
