# Page history preparation and verify available funding parents

## Observed failure

On December 19, the history worker rejected transactions containing 37-80 inputs
at `history oversized: more than 32 outpoints`, before parent collection ran.
The affected transactions sampled were only 21-42 KiB. A second 32-parent proof
limit would block preparation after resolving the first failure.

Of 161 distinct parents sampled from three affected transactions, the owned REST
returned 126 bodies and 35 HTTP 404 responses. One available body is version 0,
which the history verifier currently rejects. This sample does not establish
that absent bodies are absent from every archive.

## Change

Read affected outpoints in pages of 32 using set-based SQL, including missing
rows, inside one repeatable-read preparation snapshot. Keep the existing 256
input frontier, 32 output mutation boundary, and 2 MiB complete proof budget.
Canonical admission re-reads every page and compares the complete snapshot.

Read distinct retained and cached parent bodies in SQL pages of 32. Parse and
verify each parent once per verification pass. Replace the 32-parent proof count
ceiling with the existing byte budget. Preserve full parent bodies and all
acceptance, identity, reorg, and canonical ownership checks. Historical dependency
checks inspect all bounded pages of pending parents. Only authenticated ordinary
change can be excluded from a dependency; parent ancestry remains unresolved.
Live preparation keeps its existing single-query allowance.

Allow the history parent verifier to verify ordinary version-0 bodies with the
existing consensus library. Reject covenant bindings on version-0 evidence,
which does not commit to those bindings. Preserve the existing version-1-only
`output_commitment_matches` contract used by direct sync.

## Limits and remaining work

Fetching a covenant parent does not establish its current acceptance or import
its state. This change does not bypass missing ancestry, unavailable source data,
unsupported semantic mutations, or conflicting spends. Coverage stays incomplete.
Transactions above the remaining byte or mutation boundaries remain reviewable.

## Verification

Reproduce the 80-input failure against the old code. Verify complete multi-page
snapshots, 80 distinct parent proofs, canonical commit and receipt idempotence,
missing final-page evidence, altered version-0 outputs, and uncommitted bindings.
Run hosted Rust, PostgreSQL, and direct-sync checks at the final revision.

## Rollout

Deploy the reviewed pinned writer and repair-worker image with one canonical
writer. After both report the expected revision, retry only jobs whose retained
error is the old 32-outpoint limit through the existing `history_retry` operation.
Keep attempts and obligations; no cursor jump or journal deletion is required.
Verify actual completed receipts, remaining failure causes, live publication,
and API freshness. Worker batch duration is not accepted-to-queryable latency.
