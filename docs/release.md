# Version policy and release checks

## Version boundaries

The root package uses `0.minor.patch` while the interfaces evolve. Patch changes preserve the documented APIs, CLI names, event formats and existing state. Incompatible changes require a new minor version, migration notes and tests for the previous supported state. Release candidates use an `-rc.N` suffix. Pin the full Git commit when evaluating a candidate. The embedded package has an independent manifest. See [protocol compatibility](compatibility.md) before integrating either entry point.

Security fixes target the current development line. Earlier checkouts have no guaranteed backport window. Report problems using the [security policy](../SECURITY.md).

## Reproduce a candidate

Use a fresh full clone on a supported Node version with Git, tar and local loopback access. No provider account, existing service or live configuration is required.

```sh
git rev-parse HEAD
node --version
npm --version
npm ci --offline --ignore-scripts --no-audit --no-fund
npm run verify
npm run test:upgrade
```

- Verify the exact commit and diff. Review the source, history, attribution and both MIT license files. Retain the original Agent Watch Runtime contributor notice. Review new third-party material separately.
- Compare the root `files` list with the intended payload, including tests and synthetic regression fixtures. The package check compares the packed inventory, installs with an empty cache and runs the installed demos, SDK and CLI. Record the file count and SHA-512 integrity value with the Node and npm versions. Use the [pinned install guide](setup.md#install-a-pinned-public-checkout) to keep a local tarball.
- Both manifests keep `private: true`. The Node packages declare zero third-party dependencies. Operator-supplied adapters and the optional [Python source check](sources.md) have separate requirements and trust boundaries.
- Upgrade checks exercise a synthetic store across the [public baseline](https://github.com/wxyz-claw/agent-event-runtime/commit/7ae4c29e1a1a8a1c58f7682fdd34ffe467d4b08c), the candidate and rollback. Check pending bytes, receipts, dispositions and duplicate suppression. A host must verify its own authorization and state continuity before upgrading or rolling back.
- Check the exact PR and merged revision on GitHub-hosted runners. CI uses read-only repository access for static checks and all supported Node jobs. The Linux service recovery fixture runs only in the isolated Node 24 CI job as part of this process. It is outside local verification.
- Audit privileged workflows separately. The main-branch review queue labels a matched PR without checking out code. The optional owner-mention assistant has write permissions, OIDC and external authentication. It is outside the verification path. Keep credentials out of contributor checks and review any change to privileged triggers, permissions, checkout or pinned actions independently.

Record the final revision, review outcome, compatibility limits and package evidence before proposing distribution. A merge alone does not authorize a tag, registry upload or deployment.

## ADR 0003 · Check the installed candidate

2026-12-29 · Runtime maintainers · Root checkout and tarball

The [baseline package check](https://github.com/wxyz-claw/agent-event-runtime/blob/231f046be1736e2c2cde4672e9ac3596ce33ca1c/scripts/check-package.mjs) compared file names and exercised installed code. An unintended data file explicitly added to the manifest or a lifecycle hook could still pass an offline install with scripts disabled. The [static regression](../test/static.test.mjs) exercises both cases.

Keep the explicit manifest and limit paths by purpose. Compare installed bytes before running installed tools and repeat the [recovery check](../test/recovery-demo.test.mjs) in the clean consumer. This preserves the existing 0.2 API and avoids a second distribution build. The check assumes Node and npm preserve source bytes. It costs an extra read of each packaged file. Revisit if a supported installer transforms files or an intentional new file type is needed. Hold a failed candidate and use the previous verified checkout until a reviewed fix passes. No store rollback is required for this packaging change.
