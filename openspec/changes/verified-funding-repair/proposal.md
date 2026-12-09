# Repair retained funding dependencies under V2 ownership

The fresh DEV dataset is caught up with TN10, but catch-up does not prove complete
starting token state. Some pending identities are ordinary KAS funding outputs
that were correctly omitted from covenant_utxos. Other obligations depend on
pre-reset P2SH state. These cases need different recovery paths.

This first repair lane supports only ordinary funding whose parent body and
canonical receipt are already retained in V2. It hydrates a pending child's
input script, amount and address without importing the parent's other outputs.
An operator previews one mature candidate, verifies node checkpoint continuity,
and rechecks the exact proof under the coordination lock before admission.

A dedicated funding_repair step retains the original child and copied parent
bodies. Their original receipt/source steps remain pinned against retention.
The executor rechecks canonical evidence and earlier dependencies, then commits
replay, resolution and the exact cursor together. Projection publication uses the
existing V2 protocol. Release keeps API readiness false until the next normal
live VSPC cycle reconciles any removals and publishes a verified generation.
A crash resumes the durable repair without duplicating effects or receipts.
Descendants may use the same lane without new funding proofs once all required
covenant parents are present and earlier pending dependencies have resolved.
Missing covenant state still rejects admission. Regression coverage must include
root repair, descendant replay, duplicate execution and descendant removal.

No network fetching occurs under a database writer lock. SQL, ownership,
integrity and capacity failures remain explicit. Expected unsupported candidates
fail admission without creating an active plan. The normal ingestion cursor is
never reset and no unrelated parent UTXO becomes active.

Deploy the step-constraint/index upgrade and updated database retention guard
before using the new command. Stop/drain the regular writer, repair one candidate,
then resume live intake. Retention and admission share the permanent control lock.

This lane does not resolve old P2SH state, before-start funding without retained
source receipts, or complete global balances for old tokens. Those limitations
remain visible. New-token-only scope versus recovery of old current balances is
a separate product decision; do not remove the global completeness fence merely
because ordinary funding repairs pass.
