# Indexed coordination fence

DEV inspection found a 30 MB `shadow_v2.control` heap containing one live row.
The fence's unqualified singleton lookup scanned 3,839 buffers. Read-only EXPLAIN
measured 11.7 ms without a predicate versus 0.5 ms using `WHERE singleton` and the
existing primary key. Vacuum was running; no long transaction was observed.

Migration `013_indexed_fence.sql` adds the enforced singleton predicate to the
fence's locked lookup and heartbeat update. Epoch, owner, active plan, applying
status, session settings and the row lock are unchanged. It neither removes a
safety check nor changes data or durability. The full coordination suite runs
against the replacement on PostgreSQL 15/16, including rollback, takeover,
publication and read visibility. A test compares the function body with its
original definition, allowing only the two access predicates to change.

## DEV qualification

Apply only after CI and review pass. Save `pg_get_functiondef` for rollback and
verify the live definition is the expected predecessor. Apply in a transaction
with bounded lock and statement timeouts; no service restart or data rewrite is
needed. Record before/after catch-up and public browsing/trading-read latency.
Restore the saved function if performance or safety regresses.

New and restored datasets need this explicit shadow migration after base
coordination provisioning. It does not change the format or decoder version.
Keep older migration files immutable. Physical heap reclamation and tuning other
singleton queries are separate work; this change addresses the hot fence only.
