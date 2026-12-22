# Scope serving proof memory fallback

Dense publication still performs full validation of all 39 foreign keys when
its incremental proof becomes incomplete. The event-count fallback has already
been removed. The remaining key-byte overflow sets the entire proof incomplete.
This change addresses that reproducible path; live logs do not yet distinguish
byte overflow from other incomplete-proof causes.

When adding a key would exceed the existing shared byte budget, mark that
constraint for full PostgreSQL validation and discard its retained keys. Keep
observing later effects for other constraints. Missing row evidence, schema
changes, and incomplete projection pages retain global fallback.

Validation must show that retained bytes remain bounded, unrelated constraints
remain incremental, and violations arriving after an overflow are rejected.
This is one publication improvement, not proof of two-second transaction-to-API
latency. Recent live canonical transfer also took several minutes and requires
separate profiling. No safety checks are disabled.
