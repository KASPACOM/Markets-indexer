# Qualify grouped historical evidence without losing the catch-up window

The first full-copy inspection completed its large action and UTXO scans, then
rejected a 29,222,734-byte JSON row in `historical_acceptance_maps`. This table
stores grouped evidence: its schema permits 64 MiB of window bytes and 16 MiB of
cohort bytes, which expand to up to 160 MiB of hex in the canonical row JSON.
The generic 8 MiB row limit cannot represent that existing schema.

Give only this audit table a 192 MiB proof-row bound. Other tables and all runtime
transaction, RPC-frame, undo and queue limits retain their existing bounds.
Hash exactly the same PostgreSQL row JSON bytes on the server. Return only the
row length and SHA-256 digest to the client. Materialize the JSON expression once
per row so size checks and hashing do not serialize grouped evidence repeatedly.
Reject rows above the table-specific limit with table, row ordinal and byte
counts, without recording their payload.

Scan small tables before large tables so metadata problems surface early. Keep
lock acquisition in its existing deterministic order. Log table start, every
million hashed rows and completion. Preserve the manifest format, multiset hash,
duplicate counts, every retained table, active UTXOs and both adoption rechecks.
Failed attempts do not provide reusable proof receipts.

Validate the original large-row failure on disposable PostgreSQL, prove digest
identity, verify that both table-specific and default bounds still reject, and
run the complete adoption suite on PostgreSQL 15/16. Before retrying the real
copy, verify the oversized table directly, renew signed provenance through the
existing attestor, and check that the exact seed block and RPC chain remain
available. Retention and catch-up admission are live checks, not inferred from
REST health or a configured retention duration.
