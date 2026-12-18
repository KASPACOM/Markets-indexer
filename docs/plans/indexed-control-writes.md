# Indexed undo and cursor accounting

After migration 013 fixed the ownership fence lookup, two frequent writes still
scanned the entire singleton control heap: `guard_write` updates revision and
retained-byte accounting for each guarded mutation, and `finish_step` advances
the revision before recording its journal entry. DEV's heap is now 54 MB.
Read-only EXPLAIN selects a sequential scan for the original updates and the
existing primary key when `WHERE singleton` is added.

Migration 014 adds only that predicate to those two updates. The primary key and
CHECK(singleton) select exactly the same row. The calls to the ownership fence,
undo byte limit, preimage records, cursor validation, revision increments and
journal inserts remain identical. No index, data, retention or resource-limit
change is required.

The complete coordination suite runs after migrations 013 and 014 on PostgreSQL
15/16. Additional tests restrict the new function-body changes to the two update
predicates and require keyed UPDATE plans after heap growth. Older migration
files remain immutable; apply 014 explicitly after 013 on new/restored datasets.

For DEV qualification, save both live function definitions and verify they match
the reviewed predecessors. Apply in one transaction with a bounded lock wait and
statement timeout. No service restart is needed. Compare checkpoint throughput,
publication lag and the same public discovery, covenant, orderbook, valid quote
and spendable-output reads. Restore both saved definitions on regression.

Repair-queue scans are assessed separately using read-only query plans and live
activity sampling. Aggregate queue counts legitimately visit multiple rows; add
an index or rewrite only when its measured cost warrants the extra write work.
