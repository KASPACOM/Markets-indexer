# Index the canonical active-output consistency check

The canonical completion query joined every active output to its creation block. DEV EXPLAIN shows about 74,000 index probes, and a captured completion logged 2.88 seconds for this check alone. Smaller source windows can repeat that cost more often.

Split the predicate into two indexed existence checks: active outputs with a spend marker, and active outputs attached to a noncanonical block. Preserve the inner joins, including their treatment of absent blocks and NULL flags. Add partial indexes for inconsistent active spends, noncanonical block hashes, and active creation blocks. PostgreSQL maintains the indexes transactionally with ordinary writes and reorgs.

Build the indexes concurrently before switching workers. Validate all three indexes are ready and valid. Keep the existing query result, failure fence, timeouts, records and canonical ownership rules. Rollback retains additive indexes.

An isolated PostgreSQL 16 comparison matched 32 truth-table cases. With 500,000 valid active outputs, the original query took 112 ms and the indexed query 0.025 ms on that fixture. This is query-level evidence, not live ingestion latency. Require PostgreSQL 15/16 parity, mutation and rollback checks, an indexed large-fixture plan, reviewed source, green CI, and live EXPLAIN plus catch-up measurement before claiming recovery.
