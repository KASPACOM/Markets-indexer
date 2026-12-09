# Internal V2 audit and restore hardening

## Objective

Review the merged Markets-indexer V2 implementation across recovery, database integrity, ingestion, API consistency, restoration and security while DEV remains paused. Pin the reviewed baseline and separate source review, reproduced behavior and live evidence.

## Findings and changes

The [audit report](../../../docs/audit/internal-20261209.md) records three reproduced restore/export defects and dependency findings. Restore must validate state and identity before publishing any database changes. Backup/archive decoder labels must match stored seed provenance. Compatible dependency patches must preserve the Kaspa SDK revision and decoder pin.

## Delivery

1. Proposal and audit report.
2. Restore/export fixes and compatible lockfile updates.
3. Failure-injection, full-schema restore and concurrency regressions, with PostgreSQL 15/16 CI.

## Acceptance

- Failed validation or a process crash before COMMIT leaves the target empty.
- A valid backup restores after the source databases are removed.
- Incorrect instance/decoder identity is rejected.
- Recovery takeover cannot bypass an in-flight writer or reuse stale consumer completion.
- Reviewed import hashes and decoder compatibility remain consistent.
- Combined revision passes hosted checks; remaining dependency and deployment limitations stay explicit.

Live deployment, pruning, source admission and consumer cutover remain outside this change.
