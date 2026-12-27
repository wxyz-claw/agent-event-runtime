# Events MCP regression checks

Run `npm ci --offline --ignore-scripts --no-audit --no-fund` and `npm run verify`
from the repository root. Verification includes both runtime entry points. For a
focused run, use `npm run test:events`. It needs a local loopback socket, process
signals and disposable owner-only directories. All data is fabricated. Receiver
fixtures bind to an ephemeral loopback port and never contact a provider.

| Failure to prevent | Evidence checked |
| --- | --- |
| A restart replays old records or a renewal resets the outbox | Quiet independent baselines, unchanged checkpoints, stable generations, exact signed retries and unsubscribe in a child stdio session |
| A failed or partial read looks like a successful scan | Retry deadlines, stale authorization, retained gaps, proof-bound closure, bounded pause history and checkpoint commit order |
| Queue overflow prevents durable retries | Boundary and overflow, principal and epoch fences, rollback, per-peer failures, restart, fairness, retry limits and cross-scope capacity |
| A slow source stalls the rest | Per-source jobs, deadline wakes, enrollment fairness, shared delivery budgets and quiescence |
| A dead writer blocks restart or two writers publish | Lease ownership, crash recovery, temporary files, permissions and writes fenced on uncertain durability |
| A lost callback response is mistaken for durable success | Stable event IDs and bytes, ACK reconciliation, post-rename errors, interrupted batches and expiry or revocation before retry |
| An effect gets repeated or inferred from a transport ACK | Receipt-bound claims, completion and readback, capacity, stale fences and real child termination at ten persistence boundaries |
| A host dependency slips into the standalone core | Source inventory, import restrictions, offline pack and install, byte comparison, installed tests and a signed synthetic demo |

The [case inventory](../regressions/events/cases.json) records required file and
test names. The [reporter](../scripts/events-reporter.mjs) checks structured
Node test results. Deleting a case, renaming it without updating the inventory,
skipping it or substituting an unrelated passing test fails verification. When
changing a test, review the original assertion and update the relevant entry
in the same change. Add a reproducer for each newly fixed failure.

The three [quiescence characterization cases](../regressions/events/maintenance-contract.test.mjs)
record current limitations. A zero scan count does not establish that external
capture has stopped. Restart does not preserve quiescence, and direct
authorization may still run.

## Checks requiring Git history

In a full clone run `npm run test:upgrade`. CI extracts the first public Events
MCP release by commit and moves a nonempty store forward and back, checking the
pending bytes, acknowledged receipts, completed disposition and manual retry journal. An unavailable
baseline fails the check. Each supported Node job also runs the full verification
above. The static job checks whitespace against the comparison commit. The
quality gate requires all four jobs. Hosts retain their own integration, reader,
configuration, process supervision, installation and release rollback checks.
