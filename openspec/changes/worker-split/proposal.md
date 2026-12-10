# Separate canonical ingestion from serving

The current runtime fetches, applies, projects and publishes each small source
window sequentially. The December 10 baseline observed 3.16 score steps per
second against 9.71 at the node, with a growing gap. These are historical
measurements, not a throughput guarantee for this change.

Implement one ordered canonical committer, bounded source preparation, an
independent history/repair queue, and two alternating serving databases on the
existing host. Preserve the current checkpoint and all relevant state. Catch up
in order before claiming live readiness.

## Correctness boundaries

- Source ordering and confirmation evidence remain authoritative. Preparation
  may overlap application; prepared windows carry their base hash. Recheck that
  hash under the ownership fence before committing. Discard stale preparation.
- Canonical effects, undo and cursor remain atomic. Canonical completion records
  the plan, revision, decoder and row-change boundary. It cannot publish API
  readiness. Old binaries must reject the new explicit database format.
- Repair workers prepare evidence and submit bounded work to the single
  committer. They never write current state independently or advance ingestion
  past missing committed effects. Each dependency has durable retry progress.
- Serving copies contain the reviewed public domain schema and coverage data,
  without the canonical transport/journal archive. Replay ordered changes into
  the inactive copy, project there, and verify an exact manifest before switching.
- Each API request pins one bank and generation. A bank cannot be rewritten
  while readers hold it. Reorg invalidation precedes canonical rollback.
- Serve a verified snapshot for at most five seconds of actual checkpoint age.
  Recent publication alone does not make an old checkpoint fresh. Missing
  history and unresolved identities remain explicit under existing DEV policy.
- Retain change evidence until both serving cursors and recovery requirements
  permit retirement. No general pruning is introduced by this work.

## Initial resource limits

Four concurrent body requests, two decode workers, two prepared windows, 64 MiB
prepared-payload budget, and the existing per-window transport/cache limits.
History prepares at most two repairs concurrently and submits one plan at a
time. It yields to live pressure and ingestion lag over five seconds. Pools are
bounded; mutation authority is scoped to transactions, not pooled sessions.

## Qualification and release

Ship proposal, implementation and tests as a review stack. Keep the existing DEV
deployment unchanged until the combined release passes PostgreSQL 15/16 CI and
qualification against an isolated restored dataset. The restore, WAL and two
compact banks require an explicit disk budget and the existing physical reserve
guard. No new AWS infrastructure is needed.

Tests cover out-of-order fetch completion, queue saturation, stale preparation,
reorg invalidation, crash/restart/takeover, row replay with cascades, pinned API
reads across bank switches, stale-serving expiry, missing-parent isolation and
same-checkpoint legacy contract parity. Measure preparation, application,
projection and publication separately. Require at least 1.5 times the measured
node rate for 60 minutes, a shrinking backlog in every 15-minute interval, then
24 hours near tip with p95 lag at most five seconds. Funded order/fill and fee
waiver accounting remain a separate final gate.

Cutover requires a stopped old writer, resolved active plan, verified snapshot,
explicit format migration and two bank seeds from one consistent checkpoint.
Only one canonical owner runs. After new-format commits, rollback uses the
snapshot plus retained replay; pointing the old binary at the new DB is invalid.
