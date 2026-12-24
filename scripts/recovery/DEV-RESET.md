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

## Validation

```sh
python3 -m unittest discover -s scripts/recovery -p 'test_*.py' -v
node --test scripts/recovery/test_collect.cjs
```

Tests cover conflicting or truncated observations, exact integer amounts,
backend identity arrays, output limits, absent containers and backup/provision
gates. They do not establish live recoverability or authorize cutover.
