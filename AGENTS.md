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
interrupted, check merged PRs against the recorded reviews, including PRs
missing the pending label. Reuse existing findings and comments. If the queue
fails, verify the exact merge and complete the same handoff and labels
manually. See [ADR 0002](#adr-0002).

Work within the requested scope. Direct pushes to `main`, force pushes, history
rewrites, branch deletion and merging another author's PR are outside this policy.

For automatic CI triggers and rollback criteria, see [ADR 0001](#adr-0001).

## When to record a decision

When deciding a lasting change to the public runtime contract, supported consumers or the order of release and review, write a short ADR beside the affected project guide using the [decision template](#adr-template). Include cross-service contracts, recurring failures that lead to lasting restrictions, and changes to release gates, safeguards or rollback policy. Routine fixes and minor refactors need no ADR.

### ADR template

Record date and owner, original hazard and evidence links, assumptions, scope, alternatives and tradeoffs. Which synthetic consumer and version boundary prove compatibility? Use public evidence only. Link the merged revision in the existing review. State the choice, regression check, rollback and revisit or expiry trigger. If a release stalls, consult the originating ADR and recheck the risk. Link a superseding decision both ways and preserve the original.

## Repository destination

For already authorized branch or PR work, use the public repository `wxyz-claw/agent-event-runtime`. Before pushing, verify the effective push URL and current GitHub visibility. Stop if either cannot be verified or the destination or audience changes. This grants no permission and leaves existing review and publication rules in force.

## ADR 0001

2026-12-27 · CI maintainers · Applies on merge

The original [compatibility workflow](https://github.com/wxyz-claw/agent-event-runtime/commit/1181141) ran on every branch. [Branch](https://github.com/wxyz-claw/agent-event-runtime/actions/runs/52087581019) and [PR](https://github.com/wxyz-claw/agent-event-runtime/actions/runs/52087586787) shared head 98cc6b9 and the PR merge tree equalled the head tree. Keep all supported Node versions. Node 22.13 alone [caught the CLI regression](https://github.com/wxyz-claw/agent-event-runtime/actions/runs/52087286487). Keep the aggregate gate, package and service checks.

Among recent runs, 10 PR heads also had branch push checks spanning
470 seconds in aggregate. These overlap and include queue time.
They do not measure billed time or delay. Reusing a branch result for a PR
could miss an updated base. Instead, keep the integrated PR, main, tag and
manual triggers. Keep local verification before push and independent
post-merge review. Before a PR opens, a feature branch has local checks only unless a
maintainer requests a manual run. Do not release directly from it.

This assumes main is the only release branch and changes go through PRs.
Restore unrestricted pushes before adding another release branch, allowing a
non-PR release or relying on pre-PR remote validation. Reassess after the
first PR and main checks. If a required result goes missing, revert this
trigger change and keep the release held. Preserve history by supersession.

## ADR 0002

2026-12-27 · CI maintainers · Queue review from a trusted main update

GitHub's [public repository event policy](https://docs.github.com/en/actions/reference/security/securely-using-pull_request_target#default-policy-for-pull_request_target)
blocked the old label workflow before any job started on eight merges, from
[PR 13](https://github.com/wxyz-claw/agent-event-runtime/actions/runs/49670067993)
through [PR 21](https://github.com/wxyz-claw/agent-event-runtime/actions/runs/52137567311).
Keep that protection. A fork PR token may lack write access. Instead use only
an ordinary update to main and the existing pull request permission, without
checking out code or interpreting commit messages.

Each merge updates main separately. The [commit association API](https://docs.github.com/en/rest/commits/commits#list-pull-requests-associated-with-a-commit)
matched all 14 previous merges to exactly one PR by repository, base and
merge SHA. Require that match before labeling. Missing or ambiguous evidence
needs a manual handoff. Labels track work and never establish review.

Revisit before batch merges, branch changes or changes to event delivery.
If matching proves unreliable, use the manual procedure above and revert
the workflow change. Retain this record and link its successor.

## Guard improvements against regressions

For a material change to behavior, reliability, performance, architecture or
security, state what must remain true in the existing change record. Link and run
a test or guard that catches a regression, or add the smallest effective one. When
feasible, show it failing on the old version or a deliberately regressed fixture,
then passing on the candidate. For example, load a synthetic older store fixture
and verify that the upgrade preserves retained identities.

For performance, check results and count work on fixed inputs. Confirm gains with
a calibrated benchmark or an authorized live metric. Avoid flaky time limits. If
automation is impractical, record why, the alternative evidence or signal and when
to revisit it. Keep required checks. Skip duplicate tests and new tests for
trivial prose or configuration edits.
