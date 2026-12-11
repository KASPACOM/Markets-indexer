# Retain published projections across header-only reorgs

DEV serving loses availability when a reorg causes both banks to reverse and recompute token projections. Observed reversal takes several seconds. Some canonical reorg completions change only `blocks`, `rest_replay_removed_blocks` and `snapshot_claim_history_revision`; those changes still force full reversal under the current epoch-equality condition.

Permit reuse across epochs only when every captured canonical delta in the complete, frozen bank-to-target interval writes one of those three tables. Any protocol table, projection invalidation, cascade into another table or unknown table keeps full reversal. This restriction avoids relying on incremental projection invalidation for protocol-changing reorgs.

Retain the existing requirements: previously published bank acknowledgment, locally verified and non-building state, bounded retained undo, table disjointness between canonical deltas and retained projection writes, ordered exact-preimage replay, full projector execution, watermark and UTXO checks, FK validation, and publication under the current reorg epoch lock. No unpublished bank becomes reusable. No read-age limit changes.

Before deployment, test header-only epoch transitions against full reversal, require fallback for every non-allowlisted table and captured cascade, preserve interruption and superseded-publication tests, and compare the full-schema results using the real projector binary. Obtain hosted PostgreSQL 15/16 and regression evidence. A measured DEV observation must distinguish improved availability from complete lifecycle readiness.

This proposal does not permit general cross-epoch reuse. That broader change needs genuine protocol removal/reacceptance parity and evidence that every affected incremental projection receives correct invalidation.
