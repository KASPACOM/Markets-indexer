# Opt-in incomplete DEV reads

Sione requested a temporary environment flag on 2026-12-09 so the TN10 platform
can query available indexed data while missing evidence is repaired. There is
no token-age filter and no change to trading eligibility.

`SHADOW_ALLOW_INCOMPLETE_READS=true` applies only to the V2 API on testnet-10.
It defaults off. It permits reviewed read routes to return observed data despite
missing historical or identity coverage, with `x-indexer-coverage: incomplete`,
`x-indexer-read-mode: dev-incomplete` and `Cache-Control: no-store`.

The flag never bypasses ownership locks, active recovery, source freshness,
generation consistency, input validation, acceptance evidence checks for raw
transactions, or restrictions on mutation/payment routes. It does not resolve
pending transactions or claim complete balances. Health, metrics and freshness
continue to expose missing coverage and pending work.

Tests must prove default rejection, flagged reads without token-age filtering,
visible coverage headers, unchanged pagination/sorting, and continued rejection
during recovery, stale source, malformed transaction IDs and disallowed writes.
Startup must reject the flag outside testnet-10 or without V2 instance fencing.

Enable only after exact-revision CI and a live query check. Disable by removing
the variable and restarting the API. The writer and stored evidence are unchanged.
