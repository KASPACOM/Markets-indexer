# Repair and evidence capacity review

## Repair scheduling

On 2026-12-16, DEV had 3,902 retry jobs, 673 pending jobs and 47 jobs requiring
review. Only 150 retry jobs passed the existing family-order claim predicate;
the others correctly waited for earlier dependencies. Some eligible jobs had
more than 500 attempts. Four sampled transactions retained canonical acceptance,
but their parents included undecoded transactions and one absent from retained
acceptance/output/deferred storage. Absence here does not prove node pruning.

Migration 016 identifies the existing worker's exact empty-preparation message
as `evidence_pending`. It retains the job and incomplete coverage. Identical
failures back off to 15 minutes after three failures and one hour after twelve.
Early attempts and network failures retain the existing retry schedule, capped
at five minutes. A different failure resets the streak. Old persisted messages
are normalized when next attempted, without changing unrelated errors.

`history-retry --job ID` remains the immediate wake-up path after evidence is
supplied. It clears the failure streak and invalidates prior leases; it does not
bypass validation. Automatic evidence-arrival wake-up is not implemented, so a
newly repairable old job may wait up to one hour. No job is labeled permanently
unrecoverable based on a missing response. Family ordering remains unchanged.

Apply 016 explicitly to the canonical database under a bounded transaction after
checking the installed predecessor. The history-init path installs it after
012/014. Rollback restores the saved function and leaves existing scheduled
retry dates intact; a deliberate history-retry can wake selected jobs.

## Storage findings

The host has roughly 254 GiB used and 1.4 TiB free. At the initial observation,
logical evidence was about 104 GiB of its 128 GiB limit. The canonical database
was about 114 GiB; each serving bank was about 18.5 GiB and WAL about 3.9 GiB.
The largest canonical relations were steps (52 GiB) and undo (39 GiB).
Physical disk availability therefore does not establish evidence-budget runway.

`capacity_report.py` reads a consistent snapshot with bounded query/lock times.
It reports relation sizes, logical budget and repair counts without transaction
bodies or credentials. Capture two reports at least ten minutes apart:

```bash
# SHADOW_DATABASE_URL must name the canonical database and an authorized observer.
python scripts/hetzner/capacity_report.py > capacity-before.json
python scripts/hetzner/capacity_report.py --previous capacity-before.json > capacity-after.json
```

The forecast rejects different instance/database identities and short windows.
It is an estimate based on observed logical growth, not a physical disk forecast
or a promise of future traffic. A falling or flat counter gets no positive-growth
forecast. The tool does not install scheduling or change database settings.

## Cleanup gates

Retention is disabled on DEV. Keep it disabled until the following are proven:

- Inventory every reference from active UTXOs, relevant token history, pending
  repairs, canonical undo, acceptance receipts and both serving-bank cursors.
- Establish a verified base snapshot plus ordered archived evidence sufficient
  for replay without the original node history; verify stored bytes and checksums.
- Mark a bounded candidate range reclaimable only after its archive is verified
  and dependency closure excludes every live/recovery reference.
- Test deletion and restore in an isolated copy, including reorgs across the
  proposed floor, pending repair replay and current wallet/market parity.
- Measure actual filesystem reclamation and WAL cost; logical deletion alone
  does not shrink existing PostgreSQL files.

Do not activate the old transport-retirement timer as a shortcut. Relevant token
history remains retained, evidence limits remain enforced, and no data deletion
is part of this review. Evidence capacity is the next storage gate to resolve.
