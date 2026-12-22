# Batch serving replay setup and cursor writes

Serving already copies canonical deltas rather than whole public tables. Its
bounded pages still call the scalar replay wrapper for each row, repeatedly
switching replication context and updating the same bank cursor. A 128-row
page issues 128 cursor updates; the regression test measures these statements.

Use a single replica context and hold the bank ownership lock for the complete
page. Keep ordered per-row preimage checks and mutation execution. Advance the
cursor once, atomically with the page. Return that committed cursor to the
Python worker so it does not reread the singleton before each page.

Preserve 128-row/16 MiB limits, replay skipping, stale-epoch rejection, trigger
suppression, caller-context restoration, and full publication verification.
Install migration 024 only on serving banks under the existing builder lock.
Rollback restores the prior apply_page function; cursor and data formats do
not change.

Qualify with actual-schema holder and trade projection tests, reorg/rollback,
interruption, and repeated fresh-database benchmarks. Deploy only after checks
pass. Observe complete publication cycles and API freshness separately; a
faster synthetic page benchmark does not establish two-second visibility.
