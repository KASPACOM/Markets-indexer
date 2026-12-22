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
