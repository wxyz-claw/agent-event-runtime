# MCP Events compatibility

Choose the [subscription tools](contract.md#control-interface) for a client that
calls MCP tools and reads local history. Choose the [embedded Events host](../src/events-mcp/README.md)
when you control both ends of a webhook integration and can implement its dialect.
The two entry points share source observations. Each has its own store, event IDs,
wire format and receiver.

**Neither endpoint advertises the official MCP Events extension.** An
extension-only client must stop at discovery if
`capabilities.extensions["io.modelcontextprotocol/events"]` is absent.
Do not infer compatibility from method names or a protocol version.

## What works

This comparison uses [MCP 2026-07-28 extension negotiation](https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning#extension-negotiation)
and the [Events Beta specification](https://github.com/modelcontextprotocol/ext-events/blob/537c03d0815f422ce2b347651185164d53abbd32/specification/beta/events/events.mdx)
at revision `537c03d`. The [current overview](https://modelcontextprotocol.io/extensions/events/overview)
may change. Delivery modes and replay are optional in that revision.

| Capability | Subscription tools (`/mcp`) | Embedded host (`/events-mcp`) |
| --- | --- | --- |
| Local stdio | Supported. `initialize` and `notifications/initialized` for 2025-06-18 or 2025-11-25 | Supported. `server/discover` with 2026-07-28 request metadata |
| Official Events discovery | Unsupported. Advertises tools only | Unsupported. An enabled engine reports `capabilities.events` |
| Create a subscription | Supported via `tools/call` with a registered source and consumer | Supported via `events/list` and `events/subscribe` with scoped arguments and a verified HTTPS callback |
| Webhook delivery | Supported with the [v2 envelope and subscription headers](contract.md#webhook-and-inbox) | Supported with a signed challenge, finite renewable lease and event occurrence body |
| `events/poll` or `events/stream` | Unsupported | Unsupported. Lists webhook delivery only |
| Client cursor replay | Unsupported. `read_events` pages retained history by sequence | Unsupported. Returns `cursor: null` and rejects non-null cursors |
| Third-party client and live receiver interoperability | Unknown | Unknown |

A source can poll or keep a checkpoint even when the client cannot replay.
A webhook retry only resends a pending delivery. After a gap, reconcile with
the source or your own receipts.

## Where the embedded dialect differs

| Operation | Events Beta at the linked revision | Embedded host |
| --- | --- | --- |
| Unsubscribe | Supply the name, arguments and `delivery.url` | Also requires `delivery.mode: "webhook"`. URL alone in `delivery` returns `-32602` |
| Unknown event name on subscribe | `-32023` | `-32602` |
| Message identity | `webhook-id` is independent of `eventId`. Verification IDs start with `msg_verification_` | Uses `eventId` as the delivery ID and `verification_` for challenges |
| Receiver returns HTTP 410 | Drop that delivery and leave the subscription active | Block the subscription. A successful authorized renewal can redeliver the same bytes |

## Reproduce the comparison

```sh
node --test test/compatibility.test.mjs
```

The [offline tests](../test/compatibility.test.mjs) send JSON-RPC frames through
both exported stdio servers with the same synthetic ready condition. They use
disposable state and an in-memory callback that checks signatures with a fresh
key. They exercise the dialect explicitly after checking discovery. No external
client, network transport or live authorization service participates. See also
the [tool negotiation tests](../test/mcp.test.mjs) and [delivery regression checks](events-regressions.md).
