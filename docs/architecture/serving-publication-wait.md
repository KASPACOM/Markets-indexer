# Wait for verified publication before selecting a read snapshot

DEV observation on December 11 found 61 HTTP 503 responses in 90 half-second
freshness probes: 37 reported `serving_generation_not_ready`, and 24 reported
`serving_snapshot_stale`. The 87 available canonical checkpoint ages stayed below 2.5 seconds;
three samples had no checkpoint block.
Completed unavailable intervals lasted about 1–6 seconds during publication.
The selector currently rejects those reads immediately.

GET and HEAD requests may wait up to eight seconds to select a published, fresh
snapshot within the existing ten-second request deadline. Every failed attempt
releases its transaction, database connection and advisory locks before a short
wait. A new attempt selects the current generation, pins that bank, and rechecks
its identity and the unchanged five-second freshness limit.

The handler runs once. Expiration during handler execution remains an error.
Database errors and malformed metadata remain errors. Transaction sync and other
POST requests retain their existing behavior. An expired selection budget returns
HTTP 503 `serving_publication_timeout`; no stale or empty replacement is served.

The four-request admission limit stays in place. Waiting occupies admission slots,
so concurrent backend reads must be checked for `shadow_api_busy` and bounded
latency. This change absorbs publication gaps; it does not establish historical
completeness or guarantee availability during sustained indexing delay.

Regression coverage must prove delayed publication succeeds, stale data and
unfinished recovery never reach a handler, recovery can obtain its exclusive lock
while requests wait, generation changes are rechecked, admission stays bounded,
and cancellation and post-handler expiry release pins. Repeat the same DEV
fixture queries after deployment before claiming improved usability.
