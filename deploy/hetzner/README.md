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
readiness and query checks pass. Old AWS indexer workers stay retired. Restore the
backend only with its indexer URL updated and old queued operations reviewed.

## Scope and compatibility

Responses carry `x-history-source: fresh-dev-observed` and the observation start
in `x-history-start-ms` / `x-history-start-blue-score`. Health reports incomplete
pre-existing state. Only tokens created and fully observed after that boundary
are suitable for balance/order testing. Earlier explicit history requests fail.
Do not treat old tokens seen later as fully reconstructed lifetime state.

The imported handlers provide filters, sorts, offsets and limits. Compare them
with a checked-out legacy revision using `scripts/hetzner/check_legacy_contract.py`.
The comparison covers declarations, not funded lifecycle parity. Fresh DEV permits
reviewed indexer read routes. POST `/tx/{txid}/sync` returns a read-only canonical
observation receipt (200 decoded, 202 pending), without queueing another writer.
Forced redecoding and payment-proof routes remain unsupported. Seeded mode keeps its older coverage
allowlist. A raw transaction lookup still requires stored acceptance evidence.

## Temporary incomplete reads on DEV

Set `SHADOW_ALLOW_INCOMPLETE_READS=true` in the API-only environment file to
serve available indexed data while historical or identity evidence is missing.
The default is false; startup rejects enabling it outside a fenced testnet-10
instance. It applies no token-age or trading-registration filter.

Responses in this mode carry `x-indexer-coverage: incomplete`,
`x-indexer-read-mode: dev-incomplete` and `Cache-Control: no-store`. Missing rows
are still missing; returned balances must not be interpreted as complete.
The mode is visible in health and `shadow_allow_incomplete_reads`. Identity
pending counts and freshness remain truthful. Recovery, source-age and canonical
transaction checks still apply. Removing the variable and restarting only the
API restores strict coverage rejection. Do not copy this setting to production.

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
records. Apply `evidence-budget.sql` to set the Hetzner DEV logical budget to
256 GiB. On December 17, 2026 the logical usage was 108.44 GiB and the host
had 1.4 TiB free. This raises capacity without enabling retention or deleting data.
This initial allowance must be remeasured under token workload. Ingestion stops when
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

## Public endpoint and monitoring

`nginx.conf` terminates HTTPS for `tn10-indexer.kaspa.com` and
`dev-tn10-indexer.kaspa.com`. Cloudflare uses a hostname-specific strict TLS rule;
the zone-wide SSL policy is unchanged. Certbot DNS renewal reloads nginx.
`/metrics` exposes readiness, checkpoint, source age and evidence budget.
`/host-metrics` exposes disk headroom and the last storage-interlock check.

The Argo `markets-hetzner-monitoring` application owns scrape and Telegram alert
resources only. It creates no AWS database, disk, indexer pod or load balancer.
Old AWS alerts remain muted. The operator VPS runs `health_probe.py` through the
existing Marko cron and retains the independent TN10 source-node monitor.
Short canonical batches can delay a read for up to one second before the API
rejects an unavailable generation; lock waits remain subject to the request deadline.

### Dense-window runtime headroom (December 17, 2026)

The writer stopped at the 64 MiB join-cache bound even with a one-block prefix.
The replacement budgets are 512 MiB join cache, 256 MiB fetched bytes, 2,048
fetched bodies, 128 MiB prepared effects, 256 MiB serialized plan, 16 MiB event
metadata and 2,048 removed blocks. The writer container receives 16 GiB RAM.
Keep canonical ordering, evidence verification, publication fencing, and the
250 GiB / 80% filesystem guard. These are allowances, not preallocations.
Decoded objects and temporary copies can exceed the accounted byte totals.

Apply `processing-budget.sql` to the canonical DEV database before the writer
upgrade. It permits 512 MiB of JSONB plan text (including whitespace expansion)
and 262,144 steps. Existing migration checksums stay unchanged.

Verify the candidate with the crawl suite (including dense acceptance, body
overflow and removal-fence tests), import verifier and runtime image smoke.
After deployment confirm the checkpoint passes the blocked block, measure
block-time lag and container memory, and check API health and discovery.
Raising budgets does not implement chunked recovery or guarantee every valid
future workload fits. Retention and overflow handling remain separate work.

Rollback the writer by restoring the previous systemd override and immutable
image. The larger logical budget can stay: lowering it is only valid while
retained bytes fit the old budget. Never delete evidence to force rollback.

## Dense canonical preparation

Run `tn10-shadow-indexer migrate-paged-preparation` as the coordination schema owner
(or apply the equivalent `deploy/hetzner/paged-preparation.sql` psql wrapper)
before deploying a writer with disk-backed preparation. This explicit upgrade
adds `begin_paged` and removes aggregate per-plan ceilings. Migration 017 supersedes
`processing-budget.sql`; do not reapply that older script after this upgrade,
because it reinstates aggregate limits that reject paged plans. It preserves immutable
plan identity, the 8 MiB per-evidence-row constraint and the retained-evidence
budget. The writer fixes total count and byte charge before inserting all pages
in one transaction; failed admission leaves no visible partial plan.

Install the updated `markets-writer.service`. Its private bind mount at
`/srv/markets-indexer/preparation` is owned by container UID 10001 with mode 0700 and holds unlinked temporary files, bounded to
2 GiB across the writer process. Existing physical disk reserves and the
container memory ceiling remain enforced. The image root stays read-only.
The schema owner can call the new function; deployments with a separate trusted
writer role must grant that role EXECUTE on its exact signature. PUBLIC has no
permission.

After deployment, verify the previously blocked checkpoint advances and measure
node/checkpoint deltas over time. A successful dense preparation alone does not
prove catch-up, API freshness or historical completeness.

## Cloudflare client attribution

The Markets HTTPS server accepts `CF-Connecting-IP` only from the Cloudflare
IPv4/IPv6 ranges pinned in `nginx.conf`. The rate limiter remains 20 requests per
second with a burst of 100, keyed by the restored client address. Other virtual
hosts do not inherit this trust. Direct callers cannot choose their rate bucket
by supplying the header. DEV backend GETs use a service exemption for the verified NAT gateway address
`3.77.60.57` (`nat-009b53cb1e91e5780`, VPC `vpc-0982f6dff3deccfa7`).
Public clients and all non-GET requests retain the public quota. API/database
admission control still applies to every request. This trusts the DEV egress
network, not one application; unrelated workloads on that NAT also qualify.

Before changing or releasing this NAT address, remove/update the exemption.
Verify both AWS gateway ownership and an actual backend egress observation.
Never exempt a Cloudflare proxy address or trust a client-supplied header from
an untrusted transport peer. The shared-memory zone has a new name because
Nginx cannot reuse a rate-limit zone with a different key during reload.

Review ranges against https://www.cloudflare.com/ips-v4 and
https://www.cloudflare.com/ips-v6 before updating them. Do not trust all peers
or use an arbitrary forwarded header as the limiter key.

Run `python3 scripts/hetzner/test_nginx_proxy.py` with Docker to verify spoof
rejection, trusted attribution and separate client buckets. It uses an isolated
Nginx container and test-only loopback peer, without contacting DEV.

For rollout, save the existing `/etc/nginx/conf.d/markets.conf`, install the
reviewed configuration, run `nginx -t`, then reload Nginx. If validation fails,
restore the saved file before any reload. Check the Markets endpoints and
access/error logs after reload. The indexer API, writer and database need no
restart. Restore the saved file, validate and reload to roll back.
