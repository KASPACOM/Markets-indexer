# Use the serving bank's singleton key

Every captured projection row reads and updates the serving bank's accounting row. Queries without a key predicate scan the whole heap, even though its constraints permit only one live row. Repeated updates leave allocated pages behind, so the cost grows with heap size rather than current row count.

Read-only live PostgreSQL plans showed 6.2 MB and 10.2 MB bank heaps with one live row. The unqualified capture lookup scanned 761 and 1,247 buffers in 2.627 ms and 4.596 ms. Adding `WHERE singleton` used the existing `bank_pkey`, reading 4 and 16 buffers in 0.013 ms. These are individual observations, not latency guarantees.

Migration 011 adds that predicate to hot bank lookups and updates in six functions: statement guard, row capture, row replay, delta replay, page application and page reversal. The boolean primary key is non-null and has `CHECK(singleton)`, so the predicate selects exactly the same rows. The migration rejects a bank without the validated check and immediate primary key, or with inheritance.

Function bodies otherwise preserve capture, compaction, preimages, epoch checks, byte limits, transaction boundaries, replica-role restoration and permissions. No new index or data format is introduced. Seed and explicit migration install 011 last.

## Validation

The regression constructs a large singleton heap and checks the actual capture lookup and counter-update plans. Before the fix the lookup uses a sequential scan; afterward both queries use `bank_pkey`. Other tests compare all six function bodies with their predecessors, allowing only the key predicates to differ. They retain settings and ACLs and check replay, duplicate pages, missing/sealed banks, stale epochs, byte-limit failures and exact rollback.

A disposable PostgreSQL 16 benchmark used 8,000 inserted history rows and a 13.1 MB bank heap. Capture took 3.26 seconds before and 0.96 seconds after. Both variants recorded 8,000 undo entries totaling 7,574,893 bytes and restored the exact baseline. This establishes the repeated-scan cost; it does not establish full DEV endpoint readiness.

## Rollout and rollback

Pause only the projector. Under builder and bank locks, validate bank identity and durably save all six function definitions for each bank before applying 011. Check that the bank row and complete undo contents remain unchanged. Start the new projector entrypoint, preserving writer/API processes, and measure fixture-specific reads plus publication timings. Record the repair worker's existing health separately.

Rollback restores all six saved definitions transactionally on each bank and restores the previous projector entrypoint. No rows or undo records need conversion. Existing market verification and publication fences remain enabled.
