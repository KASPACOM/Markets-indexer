# Catch-up dependency-probe performance

DEV measurements on December 15 showed source preparation averaging 42 ms and canonical application averaging 1,032 ms per 16-block window. Activity sampling found repeated pending-dependency scans in the application path.

Under PostgreSQL's generic prepared plan, two EXISTS queries chose sequential scans across roughly 8,000 pending records. Read-only EXPLAIN ANALYZE measured 8.5 ms and 7.5 ms for unrelated lookups. A materialized matching CTE with identical predicates used the existing transaction and family indexes, taking 0.23 ms and 0.13 ms in those samples. These are query measurements, not end-to-end speedup claims.

Change only those query shapes. Keep transaction IDs, parents, covenant families, sequence ordering, pending status, identity reason filters and the capacity shortcut unchanged. Do not disable checks, change durability or introduce new indexes.

Tests must exercise the production SQL against pending/resolved/reverted obligations, identity and other reasons, own/parent/family matches, parent-derived families, sequence boundaries and unrelated transactions. PostgreSQL generic-plan tests must verify bounded indexed access with a representative pending backlog. Existing recovery and ingestion suites remain required.

Deploy the verified image to the DEV writer, preserve its batch ceiling and resource limits, then compare sustained checkpoint throughput, window duration and public API latency. Roll back the writer image if errors or read latency regress. TX-sync checks and scheduling stay unchanged.
