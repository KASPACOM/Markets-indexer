# Bounded reversal of inserted projection rows

The serving worker reverses a bank's projection overlay before applying a conflicting canonical interval. History projections can add thousands of rows even when the current asset set is small. The existing loop repeats row lookup, deletion and undo bookkeeping for each record.

This change batches one existing undo page when every record describes an insertion into the same ordinary table. It retains the descending undo-ID boundary, 128-record limit and 16 MiB charged-byte limit. Updates, deletions, mixed tables and unsupported table layouts use ordered row replay.

## State checks

The function locks the bank and checks its building state, capture flag and epoch before reading the page. A batch joins typed primary keys and compares each complete stored row with the captured JSON afterimage. Its deleted-row count must equal the page's undo count. Duplicate keys, missing rows and altered afterimages abort the transaction.

Target deletion, deletion of exactly the selected undo IDs and byte-accounting changes commit together. The function retains invoker security, restricted execution permissions and its scoped replica role. Final foreign-key verification still runs before publication.

The batch path excludes inherited and partitioned tables, row security, rewrite rules, active replica/always triggers and deferred primary keys. It locks the target relation while checking metadata and applying the batch. These exclusions preserve ordered behavior where one statement could differ from several row operations.

## Validation and rollout

Regression coverage compares the batch with ordered replay page by page, checks both row and byte boundaries, and injects preimage and bookkeeping errors. It covers fences, replication-role restoration, mixed operations, composite keys, special layouts and migration rollback. Full-schema worker tests use the deployed Rust projector binary with both retained and rebuilt banks.

A disposable PostgreSQL 16 benchmark with 8,000 inserted history rows measured reversal at 1.22 seconds before and 0.53 seconds after the change. Both variants restored the exact baseline and removed all undo bytes. This is a local benchmark, not proof that DEV query availability is fixed.

Migration `010_serving_undo_batches.sql` replaces only the serving bank's `reverse_page` function. Seed and explicit migration paths install it after the existing migrations. Rollout must pause the projector, hold builder/bank locks and preserve each prior function definition before changing either bank. Canonical writers and API processes keep running.

Rollback restores the saved function definitions and prior projector entrypoint. No row or undo format changes are introduced. Compare live freshness and fixture-specific API responses after deployment; reorg frequency, projection generation and constraint validation can still limit availability. Market verification and publication fences stay enabled.
