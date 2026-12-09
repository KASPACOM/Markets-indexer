# Isolate unresolved transaction identity in V2

The fresh TN10 writer stopped on an accepted transaction referencing a P2SH output
created before its coverage boundary. MissingIdentityDependency escaped the
existing decoder fallback and prevented publication of every subsequent block.

## Required behavior

- Retain the accepted body, missing outpoint and unknown scope as a durable
  pending obligation, atomically with its acceptance receipt and step cursor.
- Roll back all semantic effects before retaining the obligation. Never guess a
  covenant identity, mint a replacement genesis, or label it decoded.
- Propagate raw-only deferral through parent transactions and known affected
  families, including after a restart. Unrelated steps continue normally.
- Keep SQL, integrity, acceptance, ownership and capacity errors as hard stops.
- Preserve reorg/reacceptance behavior and retained evidence. Resolution requires
  authenticated dependencies, canonical replay and verified projections under
  V2 ownership; the legacy independent repair worker remains prohibited.
- Expose pending counts/age separately from source progress. Reject semantic reads
  whose completeness cannot be proved. Raw evidence and pending sync receipts
  remain available. Unknown family scope requires conservative aggregate fences.
- Permit a narrowly scoped native family read only if verified genesis evidence
  proves it was created after every unknown-scope obligation and it has no known
  pending family obligation. Broad owner/global queries remain incomplete.

## Validation and rollout

Regression tests cover missing parents, child propagation, unrelated writes,
exact cursor replay, reorg/reacceptance, capacity rollback and API fences. Compare
hosted CI against the exact head, review the final diff, deploy API fences before
the writer, and resume the existing plan without moving its cursor manually.
Verify advancing checkpoints, pending receipts, unrelated accepted transactions,
source health and alerts against TN10. This change does not promise to reconstruct
pre-reset token history or clear pending evidence without a verified replay.
