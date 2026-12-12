# Display read freshness

Ordinary published GET/HEAD data reads have no age expiry. Explicit `X-Indexer-Read-Policy: strict` reads require a checkpoint within 30 seconds; health and mutation paths retain freshness checks. Publication readiness, invalidation, recovery locks and read-only roles remain enforced. This preserves PR #126's availability policy.

`X-Indexer-Read-Policy: display` adds opt-in presentation integration on a closed route allowlist. Unsupported routes and invalid policy values return 400. `SERVING_DISPLAY_READS_ENABLED` defaults to false. Responses preserve their body and report `X-Indexer-Checkpoint-Ms`, `X-Indexer-Age-Ms`, `X-Indexer-Freshness` (`fresh` through 30 seconds, otherwise `updating`), and the existing serving identity headers. Responses remain no-store. Age and source lag alone do not reject display reads.

Backend presentation callers explicitly pass a display read session and collect the oldest checkpoint and incomplete coverage from required reads. Transaction builders keep their existing validation and do not inherit display policy. Backend and frontend must not expire valid display data by age. Missing or malformed metadata and actual request failures remain errors, never empty wallets or zero balances. These changes do not reconstruct missing history or prove complete coverage.

No storage migration or worker change. Enable only in DEV after integration tests pass. Roll back by disabling display opt-in. Test old published data, explicit strict expiry at 30 seconds, invalidation, concurrent publication, handler non-replay and presentation status transitions. Live deployment and funded trading remain separate verification steps.
