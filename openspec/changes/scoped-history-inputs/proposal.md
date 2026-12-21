# Replay history with independently verified inputs

An old missing covenant parent blocks later transactions by token family even when every input of a later transaction is already indexed. Keep the missing obligation unverified, but let the history worker prove a later transfer independently.

The initial path requires every input to be an indexed P2SH output with a canonical creation block, coherent spend state, matching amount/script and authenticated reveal. Every output must continue an input's native covenant family. Exact pending parent and same-transaction dependencies still block. Preparation and canonical admission independently check the bounded proof. The existing guarded write audit, metadata preservation, source output checks and reorg checks remain mandatory.

Scheduling probes at most 64 candidate bodies per claim and reserves one available lease for a plausible independent repair. Its probe position is scheduling state, never historical coverage. Unsupported or incomplete transactions remain retryable without clearing obligations or creating synthetic parent state.

Live/direct ingestion retains its current dependency policy. This does not certify complete family history, import pre-seed covenant parents, or raise repair concurrency. Rollout requires tests for missing roots, exact dependencies, malformed evidence, changed snapshots, one-time commits and fair bounded scheduling, followed by net backlog and live API measurements.
