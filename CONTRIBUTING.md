# Contributing to Agent Event Runtime

Start with the [README](README.md), the [subscription contract](docs/contract.md)
and the [repository rules](https://github.com/wxyz-claw/agent-event-runtime/blob/main/AGENTS.md). For a possible security issue, follow
the [private reporting instructions](SECURITY.md).

## Prepare a change

Use a feature branch and keep each pull request focused on one change.
For a bug, describe the expected behavior and give a small, reproducible
example. Use fabricated fixtures and disposable state. Keep real configuration,
credentials, delivery logs and personal data out of patches and discussions.

Keep the runtime and SDK dependency-free. Add a regression test for a behavior
change. A store schema change needs an upgrade path and a test that opens the
previous schema. For lasting contract or release policy changes, follow the
[decision record guidance](https://github.com/wxyz-claw/agent-event-runtime/blob/main/AGENTS.md#when-to-record-a-decision).

## Verify locally

Use Node.js 24.x on macOS or Linux for a first run. From the repository root,
install offline and run the checks before pushing.

```sh
npm ci --offline --ignore-scripts
npm run verify
```

The checks use temporary stores and loopback connections. To reproduce the
additional upgrade and rollback checks in CI, run `npm run test:upgrade`
from a full Git clone with the historical baseline available.

## Submit a pull request

Target `main`. Include the reason for the change, any compatibility impact
and the checks you ran. Share only results suitable for a public repository.

Under the [merge and review rules](https://github.com/wxyz-claw/agent-event-runtime/blob/main/AGENTS.md#changes-and-post-merge-review),
only the PR author may merge, and only after all non-review checks, including
`quality-gate`, pass on the latest commit. If you lack merge access, ask the
maintainers how to proceed. After the merge, hand off the exact merge commit
to an independent reviewer and record the full SHA and outcome on the PR.
