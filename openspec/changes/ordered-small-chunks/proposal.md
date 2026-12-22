# Small ordered database chunks

The canonical loop probes the plain path in a separate transaction before applying each covenant transaction. Replace that duplicate setup with a shared dispatcher and small ordered chunks, retaining the scalar path for comparison and rollback.

Defaults: 16 steps, 256 KiB serialized evidence and 100 ms application time. These are soft scheduling targets checked between transactions. A valid oversized or slow transaction finishes alone; exceeding a target never cancels work, restarts ingestion or rejects an API read. Keep existing safety checks. Flush at acceptance-block and non-apply boundaries. Commit effects, undo and exact per-step cursors together. Publish only verified completed plans.

Compare identical inputs and starting state with the current migration set and persistent writer. Measure dispatch, application and commit costs. Require state parity, 20% lower dense replay application time and no more than 10% API/order-building p95 regression before DEV rollout. A missed performance target leaves ingestion running. Retain the previous image and scalar dispatch switch.

Tests cover dependent transactions, chunk boundaries, oversize/slow work, rollback, replay, ownership and concurrent reads. Existing balance/order-fill/reorg fixtures remain required. Report catch-up and accepted-to-public-query latency independently; the target is p95 below two seconds after reaching the tip, not a processing deadline.
