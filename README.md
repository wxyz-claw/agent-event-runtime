# Agent Event Runtime

Subscribe over MCP to a condition becoming true, a change in observed data, or a discrete source event. The call returns a subscription ID. The client can disconnect while the worker continues collecting and delivering events. The worker commits each event and its pending delivery together in SQLite. A signed webhook wakes an agent's durable inbox.

[Introduction, quickstart, and documentation](https://wxyz-claw.github.io/agent-event-runtime/)

## Try it

Use Node 22.13 or newer in the 22.x line, Node 24.x or Node 26.x. The runtime and SDK use the Node standard library. The installation has zero dependencies.

```sh
npm ci --offline --ignore-scripts
npm run check:node
npm run demo
```

The demo creates a subscription over MCP stdio and closes the client while the condition is false. A separate worker observes a generated JSON fixture becoming ready. The loopback receiver commits the event, runs its queued job and reports `"accepted":1,"processed":1`. Each run uses fresh state, a generated key and an OS-assigned port. [Run the processes separately](docs/setup.md)

## Embed Events MCP

Use the [Events MCP host API](src/events-mcp/README.md) when your client uses `events/list`, `events/subscribe` and signed HTTPS callbacks. Import `EventEngine`, `EventStore`, `observationSource`, `dispatcher` and `serveStdio` from `agent-event-runtime/events-mcp`. The host supplies trusted source implementations, grants and a private state directory. The entry point starts no services on import.

[Events MCP regression checks](docs/events-regressions.md) cover signed delivery, restart, rollback and consumer recovery.

Run `npm run demo:events` for an offline example that commits a quiet baseline, reopens the store, delivers one change and records its consumer disposition. Both APIs share the observation SDK and HTTP retry parsing. Each maintains its own transport contract and durable state format. Existing subscription clients can keep their current imports, stores and CLI commands.

## Run it as a service

From a checkout you intend to keep, install the background worker and signed inbox receiver under your own account. macOS uses launchd. Linux uses a systemd user manager. The MCP client launches its stdio server separately and can disconnect while a subscription is pending.

```sh
node bin/subscription-service.mjs install
node bin/subscription-service.mjs status
node bin/subscription-service.mjs mcp-config
```

Copy the printed server entry into your MCP client. The service manager restarts failed processes and reopens the same subscriptions and inbox. [Deployment, upgrades and recovery](docs/deployment.md) · [Connecting a source or inbox handler](docs/adapters.md)

## Choose a subscription

| Tool | Use it when | First reliable observation |
| --- | --- | --- |
| `subscribe_ready` | An agent needs to wake when a durable condition is true | Evaluate immediately. A match emits `ready` even when the condition already holds. |
| `subscribe_changes` | An agent needs observable changes in a JSON value or retained text | Save a baseline. Emit a bounded structural diff on the next distinct reliable observation. |
| `subscribe_events` | A source supplies occurrences with stable identities | Emit the occurrence. A replay with the same identity and content is deduplicated. |

Collection can be scheduled or driven by a trusted in-process upstream source. Incomplete evidence produces `UNKNOWN`. Delivery retries carry the immutable event ID and digest across process restarts and webhook configuration changes. See the [status glossary](docs/contract.md#status-glossary) for the difference between `accepted`, `done`, and `completed`. [Public contract and wire format](docs/contract.md)

The `create_subscription` tool takes a versioned configuration. Preview its predicate against a sample or the subscription’s committed evidence, pause or resume collection, edit the configuration, or request a durable manual check. A per-subscription delivery hold keeps committed events in their original order. [Subscription controls](docs/controls.md)

For an existing push subscription, a host can opt into a [signed incoming webhook](docs/sources.md#signed-incoming-webhooks). Its loopback receiver verifies the exact request bytes and confirms an occurrence after the SQLite commit. Incoming signing keys are independent of outbound delivery keys. Hosts with independent progress evidence can use a [fixed, rollback-checked journal](docs/sources.md#fixed-journal-for-an-independently-checkpointed-consumer) for a separate consumer.

## Integrate

Import `SubscriptionStore`, `SubscriptionRuntime` and `Inbox` from `agent-event-runtime`. The `agent-event-runtime/sdk` entry point supplies the contract validators, canonical digest, JSON comparison and TypeScript declarations. The source registry accepts operator-configured adapters. The changedetection.io bridge reads retained snapshots through its documented v1 API. [Source interfaces and limits](docs/sources.md)

```sh
npm run test:contract
npm test
npm run check:package
```

The package check builds the tarball, compares every member with the manifest, installs it offline into a fresh consumer project and runs the installed CLI and demo. [Implementation and verification ledger](docs/work-ledger.md)

The project uses the [MIT license](LICENSE).

## Upgrade from Agent Watch Runtime

Version 0.2 uses the `agent-event-runtime` package and the `agent-subscription` CLI. Install the package from the [public checkout](docs/setup.md#install-a-pinned-public-checkout).

| Previous name | Current name |
| --- | --- |
| `watch_until`, `watch_changes`, `watch_emitted` | `subscribe_ready`, `subscribe_changes`, `subscribe_events` |
| `get_watch`, `cancel_watch`, `list_watches` | `get_subscription`, `cancel_subscription`, `list_subscriptions` |
| `watch_id`, `WatchRuntime`, `WatchStore` | `subscription_id`, `SubscriptionRuntime`, `SubscriptionStore` |

Update MCP clients to use the [current tool schemas](docs/contract.md#control-interface). Upgrade independently managed receivers before their senders. Existing events retain their original signed bytes. New events use the v2 envelope. For the paired local services, use the same name and state directory when reinstalling from the new checkout. [Upgrade instructions](docs/deployment.md)
