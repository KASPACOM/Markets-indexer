# Retiring consumed semantic undo

This extends the verified block-undo path. It retains all source steps, public
protocol state, acceptance receipts, and unfinished-plan undo. It does not
authorize general transaction-body pruning.

Old semantic preimages can leave the canonical database only after a restored
local base and both serving banks cover their completion. The seven-day window,
canonical coordination lock, byte limit, and atomic recovery floor still apply.

Before removing the last semantic preimage for a plan/cursor, insert a permanent
relevance pin. Classification and both historical body-retirement predicates
must recognize that pin. The database guard rejects semantic deletion without
it. Source-step guards remain enabled, including when an older maintenance tool
runs. Pins are append-only and included in full backups.

Charge each newly inserted fixed-width pin using PostgreSQL's record size plus
the existing 256-byte logical overhead convention. Subtract only deleted undo
bytes minus that charge. A cursor spanning several batches receives one pin and
one charge. A page with no positive net saving advances without deleting evidence
or inserting pins, so it cannot starve later pages.

Install the updated maintenance SQL and predicates together. The default worker
still retires block undo only. `retire_undo.py run --semantic` reports candidates;
`--apply` is a separate explicit switch. Qualify against the isolated restored
database before a bounded live canary. Measure logical savings and reusable
database space separately; deletion does not promise immediate filesystem shrink.

Required regression evidence includes pin immutability, missing-pin rejection,
cross-batch accounting, atomic rollback, classification after the last preimage
is gone, source-unavailable restore, and continued bank publication across reorg.
Live volume qualification and sustained catch-up remain separate gates.

## Automatic worker

The optional `deploy/hetzner/markets-undo-retention.service` and timer remain
disabled until an isolated full-volume restore, cleanup rehearsal, and live
canary pass. Install the tested `retire_undo.py` under the service's script path.
Write a root-only, mode-0600 `/etc/markets-indexer/undo-retention.env` containing
`SHADOW_DATABASE_URL` and the registered `MARKETS_UNDO_BASE_KEY`. Do not reuse the
API reader's credentials or commit this file. The maintenance connection needs
the explicitly installed maintenance schema's write privileges.

The timer starts one worker two seconds after the previous invocation finishes.
Each invocation is limited to 64 batches and a ten-second loop deadline.
Each batch keeps the existing 128-row, 8-MiB, 250-ms lock, and two-second statement
limits. The unit adds a 30-second hard timeout, 256-MiB memory cap, half a CPU,
and lower scheduling priority. A killed transaction rolls back normally. Lock
contention yields without deleting evidence. No second parallel worker starts.

The larger invocation allowance amortizes the two-second timer delay across
small rows. In the DEV sample, eligible undo averaged about 882 logical bytes
per row, while new evidence grew by about 4.6 GB/hour. Eight 128-row batches per
timer interval could not match that rate even before database execution time
or pin accounting. The per-transaction limits and loop deadline are unchanged.
Measure the actual cleanup rate after activation; this allowance is not a
throughput guarantee.

Check artifact availability, logical bytes reclaimed, checkpoint progression,
bank publication, WAL growth, and free disk space after activation. Stop the
timer if cleanup causes pressure or gains less headroom than ingestion consumes.
Stopping this timer does not stop ingestion. Keep the registered recovery base
and receipt while they support the replay floor. This timer does not enable
general source-body retention or shrink database files.

The installer requires the covering index in `undo_retention_index.sql`. Run that
file outside a transaction before `undo_retention.sql`; the latter rejects a
missing or invalid index. Inspect any failed concurrent build before retrying.
The worker computes a mature, backup-covered scan boundary once per invocation
and wraps at that boundary rather than traversing the younger retained tail.
