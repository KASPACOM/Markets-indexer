# Continuous history and bounded cleanup scans

The DEV writer reached its 320-GiB retained-evidence budget while the host still
had about 957 GiB free. Cleanup was repeatedly walking ineligible retained rows
before returning to old reclaimable rows. The cleanup timer and a heartbeat did
not establish that space was being reclaimed.

Compute the maximum undo ID covered by a verified recovery base and a completion
older than seven days once per maintenance invocation. Scan only through that
boundary and wrap immediately when the saved cursor is beyond it. Every deletion
still checks completed status, plan age, both serving banks, the active plan,
relevance pins, recovery floor, and byte accounting. A cached boundary can only
reduce a batch's search space; it cannot authorize a deletion. Build the covering
completion-time index concurrently before installing it on the live database.

A history job that returns the explicit empty preparation result for a known
block older than seven days moves to `needs_review` with `outside_retention`.
Its deferred record remains pending and coverage stays incomplete. This is an
active retry policy, not proof that the data was pruned. Available old jobs may
still complete. Recent jobs, unknown timestamps and network errors stay retryable.
Manual archive recovery can requeue the parked job. Existing dependency checks
continue protecting related transactions; unrelated families remain eligible.

DEV rollout also removes the fixed 320-GiB stop by setting the legacy numeric
ceiling to its maximum representable value. Physical disk protection remains
active. Apply this only to the recorded DEV instance after checking that the
storage guard timer is active, its service enforces the guard, and the PostgreSQL
volume has the required headroom. Preserve the old value for rollback; do not
restore a smaller ceiling while retained bytes exceed it. This does not promise
unlimited disk, remove transaction memory bounds, or permit deleting source data.

Install the history function under its existing owner, preserving grants and
leases. Apply the source changes after exact-revision CI passes. Verify completed
reclamation, unchanged missing-data coverage, source and canonical checkpoint
rates, both serving banks, and the node-relative gap. A passing test or responsive
API does not establish catch-up or the 24-hour latency acceptance requirement.
