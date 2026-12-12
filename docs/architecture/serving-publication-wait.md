# Published reads and freshness diagnostics

Ordinary GET and HEAD requests serve the latest consistent published bank even
when its checkpoint or source observation is delayed. This follows the legacy
kaspa-covenants API's separation between query availability and freshness health.
A 19-second-old published snapshot must not turn wrappers, orders, balances or
discovery into an eight-second 503.

Responses retain their payload and coverage scope and add:

- `x-indexer-serving-freshness`: `fresh`, `stale`, or `unknown`.
- `x-indexer-serving-age-ms`: elapsed time since the selected checkpoint.
- `x-indexer-source-freshness`: `fresh` or `stale-or-unknown`.
- `cache-control: no-store` so delayed responses are not retained by caches.

Health, readiness, metrics and transaction-sync evidence keep their freshness
checks. A successful data read does not certify fresh spendable inputs or complete
history. Backend/node input validation remains necessary before a trade.

The bank must still be published, have a valid checkpoint timestamp, and pass the
existing generation, bank-pin and recovery checks. GET and HEAD can wait up to
eight seconds for a consistent publication during recovery, within the ten-second
request deadline. Waiting releases database connections and locks between attempts.
It does not wait merely because a valid published checkpoint is old.

The handler runs once. Aging past five seconds during the handler does not discard
its result. Recovery locks remain held across handler reads, preventing exposure
of partially rolled-back data. Missing metadata, database errors, future/invalid
checkpoints and unpublished recovery generations remain failures.

Regression coverage includes delayed GET/HEAD reads, unchanged response data,
aging during a handler, stale health, invalid timestamps, source delays, recovery,
bank reuse, bounded admission and cancellation. Live DEV sell-order proof remains
a separate rollout check; this change does not fix the backend RPC client lifecycle.
