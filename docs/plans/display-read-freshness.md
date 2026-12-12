# Display read freshness

Strict reads remain the default. Explicit GET/HEAD display reads on a closed route allowlist may use the currently published bank for 30 seconds; they never bypass invalidation, recovery locks, completeness checks or read-only roles. Source proof must match the epoch and be no older than five seconds when returning data older than five seconds.

`X-Indexer-Read-Policy: display` selects this policy; unsupported routes and invalid policy values return 400. `SERVING_DISPLAY_READS_ENABLED` defaults to false. Responses preserve their body and report `X-Indexer-Checkpoint-Ms`, `X-Indexer-Age-Ms`, `X-Indexer-Freshness` (`fresh` or `updating`), and the existing serving identity headers. All responses remain no-store.

Backend callers must explicitly pass a display read session. Default repository reads, builders, claims, UTXOs, quotes, settlement and writes remain strict. Display sessions collect the oldest checkpoint and incomplete coverage from every required read and bypass caches and request coalescing shared with strict reads. Frontend display status expires after 30 seconds; failure never becomes an empty wallet or zero balance.

No storage migration or worker change. Enable only in DEV after source, integration and UI tests pass. Roll back by disabling display opt-in. Test queue cancellation, boundary expiry, stale source proof, invalidation, concurrent publication, strict builder isolation and UI fresh/updating/unavailable transitions.
