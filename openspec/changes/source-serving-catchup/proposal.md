# Restore source and serving catch-up

The December 10 split-worker sample prepared about 5.94 blue scores per second
while the node advanced about ten. Source preparation took about one second per
small window, versus a 215-ms median canonical commit. Serving also trailed the
canonical cursor. These measurements do not establish which individual node RPC
or serving stage dominates.

Keep one canonical writer and the alternating verified serving banks. Replace
four-request fetch barriers with a rolling pool, with at most twice the pool
width dispatched but unconsumed. Consume replies in dispatch order so duplicate
transaction body provenance and dependency admission remain deterministic.
Drain outstanding replies before a cache-shrink retry reuses sockets. Preserve
the 64-MiB cumulative wire budget, 32-MiB join cache, two decode permits and two
prepared-window reservations.

Keep four body sockets by default. Allow an explicit 4-versus-8 qualification
without changing memory budgets. Enable eight only after repeated equivalent
windows show at least 20 percent more throughput without source or memory
regression. Log anchor, chain, hydration and total preparation time, bytes and
window sizes. Detailed RPC logging separates response wait and decode time.

Apply serving changes in ordered database pages of at most 128 rows and 16 MiB.
Keep row preimage checks, epoch fencing, idempotent retry, atomic checkpoints and
descending projection undo. The additive migration leaves old row operations
available for rollback. Log transfer, projection and verification separately.

## Release and verification

Keep transaction-sync PRs and their worktrees untouched. Ship proposal,
implementation and regression PRs, require revision-specific hosted CI and
independent review, then deploy DEV with pinned artifacts. Stop and drain the
serving worker, run `serving.py migrate` against both banks, and only then start
the new serving worker. Canonical ingestion continues during this migration.
Keep the prior worker and image for rollback; retain all journals and cursors.

Measure node, canonical and serving progress on the same interval. A recently
published old checkpoint must still fail freshness. No cursor jumps, discarded
history, new application deadlines or acceptance bypasses are permitted.

After measuring the changed paths, qualify immutable-body reuse, evidence-size
window adaptation, batched proof transfer and source-node tuning separately.
Cache entries must never substitute for fresh canonical acceptance evidence.
Only change node resources when comparable local/remote RPC and host I/O samples
identify a bottleneck.

Acceptance requires sustained net catch-up, then accepted-to-queryable p95 below
two seconds with occasional spikes no higher than three seconds. Verify the
agreed retained history and observe 24 continuous clean hours. Until then,
report which implementation, deployment and performance gates remain open.
