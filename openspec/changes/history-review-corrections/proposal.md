# Historical repair review corrections

Copilot review of #117 found admission and lifecycle cases not covered by its
initial tests. #119 fixes the restricted worker's guard-inventory permission.
The remaining changes preserve canonical ownership and keep repair failures
isolated from live ingestion.

- Require the canonical table owner for migration, before creating any objects.
  A separate administrator may pre-create NOLOGIN worker groups, as documented.
- Distinguish an unsynced source from a wrong network. Availability failures
  retry; mismatched evidence and networks still require review.
- Change approved decoders transactionally. Supersede obsolete uncommitted
  jobs, release their evidence allowance and invalidate leases. Preserve receipts.
- Apply the same 1,000-score maturity boundary during preparation and admission.
- Recheck outstanding direct-sync requests under the canonical coordination
  lock immediately before acquiring a repair plan. Deferral leaves no mutation.

Validation covers wrong-owner migration rejection, decoder rollover with a
prepared and leased job, unchanged committed receipts, source classification,
maturity boundaries and a direct request arriving after preparation. PostgreSQL
tests use disposable databases; Rust tests run in hosted CI. Runtime and test
changes remain separate PRs. No live rollout is part of this review correction.
