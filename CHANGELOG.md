# Changelog

## 0.2.1-rc.1 (candidate)

- Reproduce an interrupted consumer, lost acknowledgement, delivery retry and idempotent handler replay with `npm run demo:recovery`.
- Compare every installed file with its reviewed source and run the recovery example from a clean offline consumer. Check package file types and npm lifecycle scripts during verification.
- Document [MCP compatibility](docs/compatibility.md), [security reporting](SECURITY.md), [contributing](CONTRIBUTING.md) and [version policy](docs/release.md).

The subscription API, event bytes, store schemas and embedded Events core are unchanged from the [candidate base](https://github.com/wxyz-claw/agent-event-runtime/commit/231f046be1736e2c2cde4672e9ac3596ce33ca1c). The root MCP server reports the new package version. This is a checkout and local tarball candidate. No registry publication or release tag is implied.

## 0.2.0 (source baseline)

The Agent Event Runtime name and subscription CLI replace the earlier watch names. The local runtime supports persistent subscriptions, configuration controls and signed inbox delivery. The separate embedded Events API has its own file store. See the [migration guide](README.md#upgrade-from-agent-watch-runtime).
