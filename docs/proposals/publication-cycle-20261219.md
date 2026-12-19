# Restore incremental serving publication

## Measured failure

On 2026-12-19, 22 DEV cycles repeatedly reversed and rebuilt the same projection
history. Median stage times were 7.8 seconds reversal, 4.2 seconds canonical
transfer, 19.5 seconds projection and 9.6 seconds foreign-key validation.
A completed overlay contained about 132 million charged bytes, dominated by
owner action history and activity feed. This exceeded the fixed 64 MiB reuse
threshold on every cycle. API snapshots aged roughly 49–74 seconds.

## Change

Give serving banks a database-enforced `projection_limit_bytes`, default 512 MiB,
restricted to 128 MiB–1 GiB. Keep half the budget reserved for the next refresh.
The existing verified-baseline reuse proof still requires acknowledgement,
canonical-table disjointness and reorg compatibility. Unmigrated banks retain
the old 128 MiB limit. Per-row and page limits stay unchanged.

This restores incremental refresh at the measured dataset size. It does not
eliminate fallback rebuilds: incompatible canonical changes, interrupted builds,
reorgs or later journal growth still require reversal. Retention and deletion
are outside this change. Log reuse decisions and full publication duration and
checkpoint age so future budget churn is observable.

## Foreign-key proof fallback

A read-only probe identified a second bottleneck: the 129th distinct key for
`covenant_active_output_order_txid_vout_fkey` invalidated the entire proof and
forced all 39 constraints through full validation. Scope key-count overflow to
that constraint instead. Release its tracked keys and byte accounting, fully
validate that FK, and preserve independent proofs. Global event/byte exhaustion,
missing evidence and schema drift still request full validation.

## Keep repeated refresh undo compact

The first canary restored fast publication but appended roughly 9 MiB of undo
in five minutes, mostly repeated owner-order and market-summary refreshes.
Migration 020 extends the existing reversible net-effect compaction to those
FK-free tables and projection watermarks. Text primary keys require deterministic
collation; foreign keys, extra unique constraints and key moves retain raw undo.
Reapplication clears compaction tags before new events can join old records.

Rollback of migration 020 must clear the three new tables' compaction tags under
the bank lock, then restore migration 015's trigger function without deleting
undo rows. This preserves reversal order across downgrade and reapplication.

## Validation and rollout

Run serving tests for both PostgreSQL versions in CI. Cover the observed overlay
size, reserve boundary, database limit enforcement, legacy-bank fallback,
interruption, reorg and exact reversal. Compare public token holders, summaries,
UTXOs and orderbooks before and after the DEV canary. Measure sustained publication
age and stage times; a healthy endpoint alone is not a freshness proof.

Deploy only the Python builder and additive serving-bank migration. Keep the
current Rust projector, API and canonical writer unchanged. Use bounded SQL
transactions and the canonical builder lock. Save the existing worker command
and new override separately. Revert the worker override if checks regress.
Do not discard rollback records to lower the database cap: restore 128 MiB only
after each bank's charged bytes fits that cap. The old worker remains compatible
with the extra bank column.
