# Worker split qualification

This is an opt-in candidate. The existing DEV services continue using format 1.
Do not migrate the live database until the complete release passes these gates.

The canonical worker has one state committer and a persistent preparation task.
It fetches up to four bodies concurrently and decodes at most two RPC responses
at once. Two slots bound prepared and applying windows together. Dense windows can use
private disk staging with a shared 2 GiB process quota.
These are logical limits; decoded objects, WAL and indexes need separate physical
measurements. The existing disk reserve guard must protect all three databases.

## Databases and credentials

Keep `markets_v2` as the canonical evidence store. Provision two empty databases,
`markets_serving_a` and `markets_serving_b`, on the same PostgreSQL instance.
The banks contain all public domain tables, acceptance coverage, and the genesis
bodies needed by API completeness checks. They exclude canonical undo, journals
and unrelated transport bodies. Each bank keeps a bounded local projection undo
log because legacy projectors enrich some source rows as well as derived tables.
Before replaying new canonical changes, the builder reverses those enrichments.

Use separate API roles with SELECT on public, shadow_v2 and serving_v2 tables and
USAGE on those schemas. Do not grant table writes, ownership or EXECUTE on replay
functions to an API role. Startup checks effective table privileges. The selector
connection needs read access to canonical metadata and advisory-lock use. For
authenticated transaction-sync hints, grant that canonical role SELECT, INSERT
and DELETE on `shadow_v2.tx_sync_requests` and EXECUTE on
`shadow_v2.request_tx_sync(bytea)`. This is queue metadata only. Bank roles remain
read-only; neither API role may mutate protocol state.

The bank builder is a trusted writer. Its bank role needs SET on PostgreSQL's
`session_replication_role`; captured cascades are replayed once, then every FK is
revalidated before publication. This permission must never reach an API role.
Use separate source and bank credentials in secret environment files. The bank
builder records an epoch; orphaned projector processes cannot continue writing
after another builder takes over.

## Isolated qualification sequence

1. Restore a verified snapshot to an isolated canonical database. Check network,
   instance, decoder, current state and exact checkpoint. Budget the temporary
   clone, two banks, WAL and sort spill before starting.
2. Resolve any active plan with the existing binary, then stop that writer. Run
   `tn10-shadow-indexer --instance-id "$SHADOW_INSTANCE_ID" migrate-split` using
   the clone's `SHADOW_DATABASE_URL`. This explicit transaction changes its
   format to 2. Old binaries refuse it.
3. Set `SERVING_A_DATABASE_URL` and `SERVING_B_DATABASE_URL` to the empty banks.
   Run `python scripts/shadow-v2/serving.py seed`. It holds one source snapshot,
   verifies public-table row digests in both banks and leaves serving unavailable.
4. Start `tn10-shadow-indexer --instance-id "$SHADOW_INSTANCE_ID" run-split
   --batch-blocks 16` with the TN10 `SHADOW_WRPC_URL`. It advances canonical
   completions without running projectors or marking the API ready.
5. Start `python scripts/shadow-v2/serving.py run`. It replays one inactive bank,
   runs `project-serving`, verifies every required watermark and swaps the
   selector. `Dockerfile.worker-split` packages this worker with the exact Rust
   runtime and PostgreSQL 16 clients. Pin its runtime image input by digest.
6. Start `prepare-repairs` as a separate process with its own bounded connection
   pool. It prepares repairs from retained canonical funding evidence. This does
   not implement archival-node reconstruction or older-token bootstrap.
7. Start the API with bank A as `DATABASE_URL`, read-only bank B credentials in
   `SERVING_B_DATABASE_URL`, and canonical metadata credentials in
   `SERVING_CANONICAL_DATABASE_URL`. Keep `SHADOW_INSTANCE_ID` and existing DEV
   coverage settings. Queries pin one bank through all handler reads. A snapshot
   older than five seconds is explicitly unavailable, even if recently published.

Canonical ingestion resumes an unfinished plan before starting source preparation.
An idle-source boundary can admit one prepared repair after checking its exact
base hash/revision and retained proofs. Repairs yield when ingestion is over five
seconds behind. Transaction-sync hints enter the bounded canonical queue through
the existing authentication and rate limits. Receipts read a pinned verified bank.
While the selector is unavailable or stale, sync returns pending without claiming
a decoded receipt or waiting for publication under a read lock. The split writer
already polls prepared intake continuously and expires abandoned hints.

Evidence retirement currently fails closed in format 2. A bank acknowledgement
alone does not authorize deletion: recovery closure and replay-floor qualification
are still required. Monitor retained bytes and physical reserve; do not disable
those guards to extend the test.

## Release evidence still required

- PostgreSQL 15/16 CI and Rust source, persistence, API and replay suites at the
  final combined commit, plus independent review.
- Source ordering/budget tests, bank switch/read concurrency, crash and takeover,
  projection interruption, reorg invalidation, and missing-evidence isolation.
- Full-schema seed and delta replay against representative restored DEV data;
  same-checkpoint API parity including sorting, filtering and pagination.
- At least 1.5 times measured node throughput for 60 minutes, backlog reduction
  in every 15-minute interval, then p95 lag at most five seconds for 24 hours.
- Connection/RSS/WAL/disk measurements with stalled workers and an off-machine
  restore drill. Keep alerts on for ingestion and serving separately.
- A funded order, fill and fee-ticket waiver with chain/indexer accounting.

After any format-2 commit, rollback requires the verified pre-migration snapshot
and retained replay evidence. Reusing an old binary against that database is not
a rollback procedure. No live cutover or readiness claim follows from fixture tests.

## Paged preparation upgrade

New initialization and `migrate-split` install migration 017. For an existing
canonical database, run `tn10-shadow-indexer migrate-paged-preparation` as its
schema owner before deploying the writer. It accepts canonical formats 1 and 2,
retains per-row and total-evidence checks, and fixes plan metadata before paged
admission. It does not initialize or duplicate a database.

Set `SHADOW_SPOOL_DIR` to a private writable disk directory owned by the runtime
UID. For the shipped container this is UID 10001, mode 0700. Preserve active
`run-split` flags and the retained-parent archive mount when adding the spool
bind mount to a systemd override.

Archive format 1 remains readable. Export and replay now stream complete plans
within the 2 GiB preparation allowance instead of loading a 64 MiB JSON file into
memory. Replay stages ordered records, validates identity and decoder, and admits
all pages atomically. Install migration 017 on restored older snapshots before
replay. Current-output imports still require fresh live-node verification.

The preparation directory must share the guarded database filesystem. The shipped
unit verifies device identity before startup. Preserve this check in local service
overrides. Constraint replacement commits before the separate validation scan,
so validation holds no exclusive DDL lock on the live plan table.
