# Hetzner fresh DEV runtime

Use the reviewed image's immutable image ID in `/etc/markets-indexer/image.env`
as `MARKETS_IMAGE=sha256:...`. Keep credentials in root-owned mode-0600 env files,
never in this repository. The writer env file contains `SHADOW_DATABASE_URL`,
`SHADOW_INSTANCE_ID`, `SHADOW_WRPC_URL` and `RUST_LOG`. The API env file contains
`DATABASE_URL`, the same `SHADOW_INSTANCE_ID`, and `RUST_LOG`.

PostgreSQL 16 runs on loopback port 55432. The database owner is a non-superuser;
keep the separate administrative credential offline from the runtime containers.
Initial server settings are 4 GiB shared buffers, 16 MiB work_mem, 50 connections,
4 GiB max_wal_size, 4 GiB temp_file_limit per process, a 20 GiB container memory
limit and eight CPUs. WAL and temp settings are not total database quotas.
Both NVMe drives are mirrored. Usable capacity is about 1.7 TiB, not their sum.

## Bootstrap and start

The operator approved discarding old DEV coverage and recreating test tokens.
`fresh-dev` refuses an existing database; do not drop a populated database to
make it pass. Choose a recent selected-chain hash from the synced TN10 node.
The runtime independently checks its block identity and selected-chain membership.

```sh
docker run --rm --network host --env-file /etc/markets-indexer/runtime.env \
  IMAGE_ID fresh-dev --anchor-hash RECENT_SELECTED_CHAIN_HASH \
  --accept-incomplete-existing-state
docker run --rm --network host --env-file /etc/markets-indexer/runtime.env \
  IMAGE_ID run --once
```

Install this directory's units in `/etc/systemd/system`, and the repository at
`/opt/markets-indexer`. After admission passes, enable the storage timer, writer
and API. The API binds only 127.0.0.1:8082. Publish it through an HTTPS proxy after
readiness and query checks pass. No old AWS worker or backend is re-enabled.

## Scope and compatibility

Responses carry `x-history-source: fresh-dev-observed` and the observation start
in `x-history-start-ms` / `x-history-start-blue-score`. Health reports incomplete
pre-existing state. Only tokens created and fully observed after that boundary
are suitable for balance/order testing. Earlier explicit history requests fail.
Do not treat old tokens seen later as fully reconstructed lifetime state.

The imported handlers provide filters, sorts, offsets and limits. Compare them
with a checked-out legacy revision using `scripts/hetzner/check_legacy_contract.py`.
The comparison covers declarations, not funded lifecycle parity. Fresh DEV permits
reviewed indexer read routes, but still rejects POST and payment-proof routes;
those require a separate writer integration. Seeded mode keeps its older coverage
allowlist. A raw transaction lookup still requires stored acceptance evidence.

## Storage policy

Keep active state, all relevant covenant/KCC20 history, evidence dependencies and
undecoded transactions. The target unrelated-data retention window is seven days.
The retention timer retires only completed transport steps older than seven days
whose outputs are ordinary P2PK, whose inputs are either absent coinbase inputs
or independently identified P2PK previous outputs, and which produced no semantic
writes. Unknown scripts, payloads, covenant bindings and deferred work are kept.
Public state, all relevant history and acceptance hashes stay intact.

Each batch advances a persisted recovery floor in the deletion transaction.
Plans/removals below that floor fail before execution, and archive export refuses
retired ranges. Restore/replay beyond that boundary needs a newer base snapshot.
Batch limits bound work; a scan cursor prevents unknown rows blocking later eligible
records. The existing 20 GiB logical evidence budget still stops ingestion when
relevant or unclassified evidence exhausts it. This is intentionally conservative:
metadata and retained relevant history still grow and require capacity monitoring.

The filesystem guard also stops the writer and API if less than 250 GiB is free
or more than 80% of the filesystem is used. It checks every 30 seconds and before
service startup. It never deletes records. Resume requires operator action after
resolving pressure. This interlock and bounded container logs prevent silent
unbounded ingestion, but are not a physical storage quota or a pruning mechanism.

Measure physical database bytes, index sizes, WAL, filesystem free space and
checkpoint growth. RAID protects against a single drive failure; arrange independent
backups before this DEV dataset becomes valuable. Keep PostgreSQL private.
