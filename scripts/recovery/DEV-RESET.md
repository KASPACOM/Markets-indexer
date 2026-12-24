# DEV comparison preparation

These commands prepare the two-installation reset described in
[`dual-dev-reset.md`](../../docs/operations/dual-dev-reset.md). They do not create
a verified seed or route traffic. Run the capture commands from the operations
VPS. Run provision and backup commands on Hetzner.

## Capture candidate evidence

```sh
python3 scripts/recovery/capture-preservation.py --output /private/new-capture
python3 scripts/recovery/preservation.py \
  --source canonical=/private/new-capture/markets_v2.jsonl \
  --source serving-a=/private/new-capture/markets_serving_a.jsonl \
  --source serving-b=/private/new-capture/markets_serving_b.jsonl \
  --backend /private/new-capture/backend.json \
  --output /private/preservation-candidates.json
```

Capture uses the `markets-hetzner` SSH alias and the `dev` Kubernetes context.
It reads the original databases in separate repeatable-read transactions and
records projected backend lifecycle documents. The files are private and each
destination must be new. A failed command retains partial output and private
stderr. Successful PostgreSQL files remain usable if a later backend capture
fails; `--backend-only` captures backend/runtime evidence in another new directory.

The merger checks source record counts and retains cross-source discrepancies,
unknown families and backend identity hints. Its output always has
`liveImportAllowed: false` and an absent anchor. Indexed active status does not
prove current spendability. Missing observations do not prove an output was spent.
`targetNetwork` identifies the requested TN10 scope. `network` remains null while
any source lacks network provenance. Explicit foreign-network evidence is rejected;
source identities and per-record observed networks remain in the inventory.
Backend projections omit signed transaction bodies and historical collections;
the result explicitly lists deferred collections and is not a backend backup.

## Provision isolated databases

```sh
python3 provision-comparison.py
python3 provision-comparison.py --apply
```

Preview checks names, ports, space and the pinned PostgreSQL image. Apply creates
only `/srv/agent1-dev-reset-20261223` and its two labelled PostgreSQL containers
and networks. Each database has separate generated credentials. Existing targets
cause an error; inspect a partial provisioning attempt before any retry. The
receipt records installation identities and private credential-file paths.

This command starts database servers only. Version-specific migrations, import
adapters, runtime roles, metrics, queues and persistent indexer services still
need qualification. No platform endpoint changes here.

## Back up the original cluster

```sh
python3 backup-original.py
python3 backup-original.py --apply
```

The existing handoff owner must yield before operators freeze the original
services. Preview names every unit that prevents the freeze gate from passing.
The API is included because it exposes mutation routes. Apply requires inactive
loaded units, zero service PIDs, independently stopped or absent producer containers,
provisioning evidence and sufficient disk space.
It never stops a service itself.

The physical backup includes the PostgreSQL cluster and serving databases. It
retains a partial archive on failure, checks service state again after capture,
checks activation timestamps and Docker lifecycle history across the capture,
and records the completed archive's checksum. Removed producer containers also
invalidate the freeze. Docker daemon restarts, clock discontinuities, unreadable
events and a full 256-event history fail qualification. The event audit requires
an actual event before a future subscription cutoff because HTTP headers alone
do not acknowledge Docker's subscription registration. This conservative gate
can reject a busy host even if only unrelated containers changed. It retains
partial output and never issues a freeze receipt when evidence is incomplete.
Its receipt explicitly leaves
`offMachineCopyVerified` and `restoreVerified` false. A successful capture still
requires encrypted off-machine storage and an isolated restore rehearsal. This
script does not back up MongoDB, configuration or image archives.

### Stream to the existing private archive

When a second local archive would exceed capacity, use the reviewed
`backup-original.py --apply --stream-stdout` through `stream-original-backup.py`.
First install the exact reviewed source on Hetzner and verify its checksum.
The receiver runs on the authenticated agent host and needs a current AWS CLI
with `complete-multipart-upload --if-none-match` support. Preview does not start
the source or contact AWS:

```sh
python3 scripts/recovery/stream-original-backup.py \
  --source-script /srv/agent1-dev-reset-20261223/tools/backup-original.py \
  --key dev-reset/combined-20261224/original-cluster-UNIQUE.tar.gz \
  --journal /root/work/combined-dev-indexer-execution-20261224/original-transfer-UNIQUE
```

Replace UNIQUE with a new operation identifier. Add `--apply` only after the
handoff/freeze and restore-capacity gates pass. This does not bypass the remote
freeze checks or its 200 GiB reserve. A 128 MiB memory-backed part buffer avoids
staging the archive on either disk; the Python block and buffer together use
approximately 256 MiB, plus CLI/process memory. Uploads are capped at 1 TiB.
The receiver enforces a 15-minute source-idle deadline and a four-hour overall
read deadline; SSH keepalives detect disconnected peers. Timeouts fail the
transfer and withhold completion rather than certifying a partial archive.

S3 completion requires the remote backup and freeze audit to exit successfully,
and refuses overwriting an existing key. Failures abort only the newly created
multipart upload. A completed or uncertain object is preserved for investigation.
The private transfer journal records the whole-stream SHA256 and object version;
its later metadata check verifies size and encryption only. Full download/hash,
`pg_verifybackup` and isolated PostgreSQL restoration remain required. Streaming
does not supply the space needed for an extracted restore. If an SSH connection
is interrupted, inspect the source backup process before retrying; do not kill
unrelated PostgreSQL sessions or delete its diagnostic directory.

## Isolated streamed extraction

On the separately selected restore host, `extract-original-backup.py` consumes
one gzip tar stream from stdin. Supply the completed transfer receipt's exact
`--expected-bytes` and `--expected-sha256`, plus a new `--destination` path.
Pin the download to its recorded S3 version or ETag and require the complete
pipeline to succeed. The helper does not fetch objects or configure AWS access.

The destination must not exist, even as an empty directory or symlink. The
extractor refuses traversal, links, special files, duplicate paths and extra
tablespaces. It bounds compressed and expanded bytes to 1 TiB and retains
200 GiB free space. Every file is written with mode 0600 within a new mode 0700
root. This avoids keeping an archive copy beside the restored data. On failure,
keep the partial directory for inspection and choose a different new destination
for a later attempt. No partial data is deleted automatically.

The extraction receipt is emitted only after full-stream checksum/size checks
and PostgreSQL 16/backup-manifest presence checks. It explicitly reports
`pgVerifyBackupPassed:false`, `databaseStarted:false`, and `restoreVerified:false`.
Next run PostgreSQL 16 `pg_verifybackup`, validate the preserved installation
inventory, set ownership on only the new scratch directory, and rehearse isolated
startup/recovery with original-version binaries and no application producers.
Only that separate evidence can establish recovery. Never use this helper on
original PGDATA or treat its extraction receipt as seed or spendability proof.

## Validation

```sh
python3 -m unittest discover -s scripts/recovery -p 'test_*.py' -v
node --test scripts/recovery/test_collect.cjs
```

Tests cover conflicting or truncated observations, exact integer amounts,
backend identity arrays, output limits, absent containers and backup/provision
gates. They do not establish live recoverability or authorize cutover.
