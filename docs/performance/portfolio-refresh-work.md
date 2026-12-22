# Reduce portfolio refresh work

A DEV read-only query profile on 2026-12-22 found 81 descriptor lookups
scanning about 347 UTXOs each. Most had none of the requested display fields.
The query normalized the same JSON separately for seven OR predicates.
An equivalent single `?|` predicate reduced one measured SELECT from 149 ms
to 92 ms. This is a preliminary sample, not a transaction latency guarantee.

The refresh also deletes every portfolio row before reinserting the result.
For 464 surviving holdings that requires 928 row changes and undo events.
Materialize the desired portfolio once, delete only absent keys, and upsert
surviving keys. Continue refreshing timestamps and source scores. Preserve the
transaction, advisory lock, guards, exact undo, price/balance calculations,
and node acceptance requirements.

Validation must cover inserts, changed balances/orders, disappearing holdings,
empty results, rollback after a trigger error, and exact undo restoration.
Compare full query results in one snapshot before DEV deployment. Measure the
whole publication cycle afterward. This does not resolve slow canonical writes
or establish sub-second accepted-to-queryable latency by itself.
