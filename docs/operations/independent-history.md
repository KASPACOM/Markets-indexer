# Independent historical repair

The existing `markets-repair` service prepares historical jobs in the canonical
PostgreSQL database. It cannot change balances, orders, outputs, acceptance,
canonical ownership or commit receipts. The existing writer applies one eligible
correction in one transaction. No new database or host is involved.

## Deployment gates

1. Require reviewed source and tests, green checks on their exact revisions, and
   a pinned runtime image containing both. Keep the existing transaction-sync
   deployment and configuration. Verify current catch-up and serving health.
2. Run `migrate-history` against the canonical DEV instance with an administrative
   credential. It builds `history_pending_inputs` concurrently before installing
   coordination tables. Inspect a failed or invalid index before retrying. The
   additive schema leaves admission disabled. Migration 008 must already exist.
3. Provision a separate login using `scripts/hetzner/provision_history_roles.py`.
   Supply `HISTORY_ADMIN_DSN`, `SHADOW_INSTANCE_ID` and
   `HISTORY_WORKER_PASSWORD` through protected environment variables. Pass the
   new worker login and existing canonical API login as `--worker-login` and
   `--api-login`. The script verifies database identity and refuses reuse of a
   canonically privileged worker. The API receives the observer role before its
   updated runtime starts. A `NOINHERIT` API login receives the narrow status
   function permission directly; its other role inheritance stays unchanged.
4. Install a mode-0600 `/etc/markets-indexer/history.env` using the restricted
   login in `SHADOW_DATABASE_URL`, the current `SHADOW_INSTANCE_ID` and the normal
   logging configuration. Use the existing pinned image file. The supplied
   service keeps the existing 2-CPU/1-GiB limit; its pool and login allow two
   connections. Stop the old repair service before starting its replacement.
5. Set `shadow_v2.history_control.mode='prepare'`. Confirm discovery, worker
   heartbeat, permissions and evidence capacity. Inspect missing-source and
   `needs_review` jobs. Preparation never certifies coverage.
6. Enable `mode='apply'` after the reviewed migration and runtime are installed.
   Preparation runs continuously within the existing connection, lease and memory
   limits. The writer attempts one small correction between live batches, at most
   once per second. Direct-sync work and active canonical recovery take priority.
   Freshness samples remain diagnostics, not a requirement for 60 perfect seconds.
   Per-job source, acceptance, reorg and publication proofs remain mandatory.
   Observe actual repair receipts and live latency before calling recovery complete.

A migration detects the approved semantic decoder fingerprint. A new fingerprint
requires a privileged migration and returns mode to disabled. The worker cannot
choose arbitrary decoder identities or expand its limits.

## Admission and limits

Each job references one retained obligation and decoder revision. Repair reads
outpoints and distinct parents in pages of 32, with at most 256 inputs, 32 output
mutations and 2 MiB of complete evidence. Pending-parent dependency checks also
page through every bounded repair input; verified ordinary change does not inherit
an unrelated parent ancestry blocker. Live preparation keeps its existing read
allowance. Missing or covenant ancestry stays unverified. The queue
allows two active preparation leases, at most 10,000 prepared jobs plus live
preparation leases, and 1 GiB of prepared evidence. Migration 019 removes the
lifetime job-count ceiling from discovery. Pending, retry, review and completed
records remain durable and do not consume execution slots. Missing evidence
stays unverified; no receipts, obligations or cursors are discarded.
`/health/history` exposes `workLimit` and `activeWork` alongside queue states.
This changes scheduling capacity only; it cannot supply unavailable parent evidence.
`migrate-history` also installs `014_history_ready_claim.sql`. It avoids leasing
children while an earlier pending obligation in a known token family remains.
Those children retain their status, attempts, and retry dates. They become
eligible through the normal claim query after the earlier obligation resolves.
Unknown families still pass through full preparation and canonical validation.
Install the migration before the faster preparation worker. A rollback can restore
the previous `history_claim` function without changing jobs or canonical records.

Preparation keeps at most two active leases. After successfully preparing a full pair of
jobs it waits 500 ms before claiming again; empty, partial, or failed passes
wait two seconds. Each job still respects its own retry date. This reduces the
fixed delay while sweeping a large blocked queue; it does not guarantee a 3x
increase in completed repairs when source evidence is missing or commits are slow.

The canonical writer admits at most one correction per second, after five source
windows or at source idle. Direct sync has priority. A preparation timeout does
not count as a completed live window. The counter resets only when a repair
commits, and the database still enforces the one-second minimum between commits.

Automatic correction uses retained canonical funding evidence. Unavailable
parents remain retryable and unverified. External-parent hydration is not enabled
by this change. A spent output or retained undecoded descendant requires a
coordinated repair decision; a single-transaction replay cannot safely repair
that entire chain. Such jobs remain `needs_review` and don't stop other jobs.

Source checks run outside canonical ownership. Admission then rechecks affected
records, indexed retained descendants, acceptance, reorg epoch and the current
publication proof under the existing writer fence. It preserves publication
proof timestamps rather than refreshing them without evidence. Admission,
semantic changes, undo, completion, receipt and job outcome commit together.
A lost commit reply is reconciled against the receipt before retrying.

The freshness sampler uses source and serving checkpoint age. Its rolling p95 is
an explicitly conservative proxy, not an accepted-to-queryable latency metric.
The acceptance capture must measure actual transaction latency separately.

## Inspect, retry and rollback

`history-status` and `GET /health/history` expose mode, worker heartbeat, pressure,
queue states, capacity and committed progress. This endpoint remains readable
when a serving bank is stale. HTTP 200 means the observation succeeded;
`coverageStatus: "incomplete"` remains explicit even when the queue is empty.
The existing API hostnames and trading response contracts remain unchanged.

Inspect individual jobs with a read-only query on `shadow_v2.history_jobs`,
including `id`, `obligation_sequence`, `state`, `attempts`, `error_kind`,
`last_error`, `next_attempt_at` and `lease_until`. Evidence contains retained
transaction data and should not be copied into alert messages.

Use `history-retry --job ID` after investigating a retry/review job. It clears
prepared proof and re-enters normal validation. It cannot bypass the safety
checks or erase a completed receipt. Three identical unexpected failures park a
job for review; missing-source retries keep their incomplete coverage visible.

Rollback sets mode to disabled and stops the preparation worker. Keep the schema,
retained jobs, receipts, cursors and applied corrections. Do not switch back to
legacy repair admission after installation; retain the updated canonical writer
with admission disabled until a separately reviewed handoff.

Monitor accepted-to-queryable p95 below two seconds, occasional latency no higher
than three seconds, queued work and current-serving parity. Completion still
requires the planned load/failure scenarios and 24 continuous clean hours.
This runbook and a green CI result do not establish that acceptance period.

During a writer handoff, inspect its systemd dependents. On this host both
`markets-projector` and `markets-repair` have `PartOf=markets-writer.service`.
An explicit stop followed by start does not restart those dependents. Start the
projector and verify serving checkpoint progress before declaring API recovery.
The canonical migration must be owned by `markets_owner`; an administrator can
pre-create the two NOLOGIN history groups before running `migrate-history` with
the canonical owner credential.

## Recovery progress corrections

Migration 020 computes each pending family's earliest sequence once per claim.
It preserves the earlier-family exclusion, retry dates, two-worker limit and
lease fencing. It does not mark blocked children complete.

Historical repair can consume a missing V1 native input from a committed parent
body when the child has a retained canonical acceptance receipt, the exact
referenced output has an authenticated binding, and the child's reveal matches
its P2SH script. This proof is kept in the plan as `covenantParents` and checked
again under ownership. It creates no parent output, acceptance or genesis row.
The family must already exist. Generic contracts and already-classified KCC20
inputs are supported; fee inputs requiring persisted state and unknown-origin
families remain unavailable. Parent creation time and complete holder coverage
are not established by this proof.

History admits fee-owner trade rows only when they exactly match the normal
projection of the repaired transaction's authenticated trade action. Deletes,
unrelated actions and changed derived values reject the whole transaction.

A history boundary gives source validation up to 250 ms of scheduling time before yielding to live work. The pending check is retained when it takes longer. A completed check that expired during a dense canonical window is refreshed at the same boundary. This does not extend the three-second evidence lifetime or place a timeout around a commit. Slow source checks can still delay history and must remain visible.

Independent input-scope recovery permits ordinary unbound P2PK KAS change alongside verified covenant continuation outputs. Every input still requires retained canonical covenant state. Unknown output scripts or covenant bindings on P2PK outputs do not qualify.
