# Reduce repeated token-summary undo

Live profiling after migrations 013/014 found 97 unchanged rows in a sample of
10,000 canonical undo records. No canonical write or undo semantics change is
justified by that sample.

The serving path is more expensive: across 297 measured cycles, projection work
had a 364 ms median and 7,925 ms maximum. Six full reversals took a median
3,792 ms. One serving bank retained 6,435 token-summary records consuming 13 MB;
repeated refreshes advance freshness fields even when balances remain unchanged.
Those records contribute to the existing 64 MiB rebuild threshold.

Migration 015 extends the existing portfolio net-undo implementation to token
summaries with exactly one bytea token_id primary-key column. Extra uniqueness,
exclusion constraints or foreign keys in either direction disable compaction.
The earliest preimage and latest result remain reversible. Key moves, row/total
byte limits, epoch fencing and mismatched preimages preserve existing behavior.
Reapplication clears token tags, retaining all records and accounting, so a
rollback cannot reconnect compaction across intervening raw history.

Seed and explicit migrate paths apply 015 after 011. For live qualification,
save and verify each serving bank's guard function against 011; apply only to
serving banks in a transaction holding the bank row lock. Bound lock waits and
statement duration. Never install this function on canonical storage. Rollback
clears token tags and restores each saved full definition under the same lock.
No API freshness, confirmation, byte threshold or retention limits change.

Compare journal growth, full-rebuild frequency, projection/validation durations
and public health, discovery, covenant and trading-read latency before retaining
the DEV change. Actual signed trades are outside this performance test.
