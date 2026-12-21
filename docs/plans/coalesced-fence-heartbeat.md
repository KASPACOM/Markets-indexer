# Reduce repeated canonical heartbeat writes

A 30-second DEV sample recorded 80,049 calls to `shadow_v2.fence`, consuming
10.39 seconds of function self time. Each call updates the same singleton row,
including repeated statement and row guards inside one transaction.

Keep the indexed `FOR UPDATE` lock, owner epoch, active plan and applying-state
checks on every call. Update only the heartbeat at a maximum 100ms cadence,
including clock-regression handling. Revision increments, undo records and
retained-byte accounting remain unchanged. The minimum acquisition lease is one
second; a committed heartbeat may now trail the last fence call by up to 100ms.
An in-flight transaction still holds the row lock against takeover.

Migration 023 is repeatable and is included in `migrate-history`. For the running
DEV database it can be applied as the canonical owner in one short transaction,
with the singleton row locked before replacing the function. No workers need a
restart. Restore migration 013 under the same lock for rollback. Neither path
changes canonical rows, ownership, journal entries or cursors. Future deployments
must retain migration 023 through the normal migration entry point.

The disposable PostgreSQL benchmark runs 10,000 calls inside one transaction.
The old function took 1.42s in both runs; the candidate took 0.106-0.107s. This is
function-level evidence, not an end-to-end throughput claim.

Validation covers write amplification, current and stale ownership, concurrent
takeover, sealed plans, long transactions, clock regression, rollback and the
existing coordination fault suite. Deploy only after reviewed source and green
revision-specific CI. Measure committed progress against the independent node
tip after rollout; healthy HTTP responses alone do not prove catch-up.
