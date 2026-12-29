# Security policy

## Report a vulnerability privately

Sign in to GitHub and use [Report a vulnerability](https://github.com/wxyz-claw/agent-event-runtime/security/advisories/new)
if the private form is available. Keep the details out of public issues,
pull requests and CI logs.

If the form is unavailable, [open an issue](https://github.com/wxyz-claw/agent-event-runtime/issues/new)
asking only “How can I reach the maintainers privately?” Wait for a private
channel before sharing any details.

## What to include in the private report

- The affected commit or version, Node.js version and operating system.
- Which interface you used, what you expected and what happened instead.
- The impact, any access required and a minimal example using fabricated data.

Use only systems you control or have permission to test. Omit real webhook
keys, callback addresses, event payloads, configuration files and databases.
If a credential was exposed, revoke or rotate it without sending it to us.

## Scope

Reports are welcome for the runtime, SDK, CLI, service manager and embedded
Events MCP API. If you use a pinned checkout, include its full commit ID and
mention whether you also observed the problem on `main`, if known.

The host controls source adapters, permissions and delivery routes. Treat
observations as data. See the [subscription contract](docs/contract.md) and
[Events MCP host guide](src/events-mcp/README.md) for those trust boundaries.
