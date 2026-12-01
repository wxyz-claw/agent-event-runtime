# Agent instructions

Read [README.md](README.md) and [docs/contract.md](docs/contract.md) before changing code. The runtime uses the Node standard library only, with zero dependencies. Run `npm run verify` before pushing. A store schema change needs an upgrade path from the previous version and a test that opens it.

Keep fixtures fabricated and publish only evidence suitable for this public repository.

## Changes and post-merge review

The author opens a feature-branch PR for every enhancement, fix or incident
recovery. Preserve tests and branch protections. Fix failing checks at the
source. Once the latest head passes
all non-review CI, including `quality-gate`, merge your own PR and report the result. Human and model reviews
happen after merge. For an outage, start a tested fix or revert PR immediately.

After merging, hand the change to an independent reviewer in the same work
session. Review what entered `main` at the merge SHA, including any conflict
resolutions. Open or reuse a same-repository issue for each confirmed problem.
Link those issues and record the full SHA and review outcome on the merged PR,
including when the reviewer finds no problems. Ship each fix through its own PR.

[GitHub Actions](.github/workflows/post-merge-review.yml) adds
`post-merge-pending` when a PR merges. After the review is recorded, add
`post-merge-reviewed` and remove `post-merge-pending`. If a handoff or run is
interrupted, resume from pending PRs and reuse existing findings and comments.

Work within the requested scope. Direct pushes to `main`, force pushes, history
rewrites, branch deletion and merging another author's PR are outside this policy.
