# Split-worker reorg regression coverage

Baseline: `6c164ec7b47375ced219aebf8b78c28b03d0d9a7`.
The [baseline verification](https://github.com/KASPACOM/Markets-indexer/actions/runs/48686313361)
passed. This proposal adds combined recovery tests; it does not change the worker
architecture or authorize deployment.

## Cases to add

- Commit part of a descendant-first rollback, lose the owner, and resume the
  same plan under a new epoch. Compare final UTXOs, actions and holder balances
  with uninterrupted replay; reject old-owner writes and premature completion.
- Reaccept the same transaction in another block, and separately replace it with
  a competing spend. Replay the replacement path and then historical duplicates.
  Preserve acceptance evidence and apply domain effects exactly once.
- Revoke transaction receipts during real removal plans. Keep balance routes
  fenced until a verified serving generation is published. Exercise concurrent
  reads with explicit synchronization.
- Interrupt a serving build with a newer reorg. The real builder must reject its
  stale target, then publish the recovered state on a later build.

## Existing coverage and remaining integration checks

| Legacy scenario | Existing V2 coverage | Addition |
|---|---|---|
| Restore spent outputs and remove orphan effects | Imported `repo` and `reorg_batch`; `shadow_v2` parity | Partial rollback followed by takeover |
| Preserve descendants after committed removal and process loss | Imported `live_recovery_pg_tests` | Format-2 ahead ledger and exact committed cursor |
| Reacceptance without duplicate effects | `shadow_direct_sync`; CLI reconciliation tests | Persist replacement effects and replay history together |
| Concurrent reads remain consistent | Serving request pin tests; worker-split lock tests | Receipt revocation during a real removal plan |
| Stale projection cannot publish | Source epoch and serving fence checks | Reorg between real projection work and selector publication |
| Missing evidence or oversized removal | Source hydration and removal-budget tests | Retain existing coverage |

## Verification and limits

Use the existing disposable CI databases and full verification workflow. Require
final-revision results from persistence, API, recovery, serving and PostgreSQL
15/16 coordination jobs. Fixtures and transaction-boundary interruption tests do
not establish live TN10 admission, process-kill recovery, complete historical
coverage or production readiness.

No additional deployed databases, public API changes, schema changes, signing,
live reorg injection or deployment are planned. If a test reproduces a runtime
defect, retain the failing case and make the smallest correction separately.
