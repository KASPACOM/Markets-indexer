# Known gaps and audit questions

Status at implementation commit `ca266c8775d3909e151f2a05c790ae57cb8672d0`.
These are disclosed scope limits and review priorities, not external audit findings.

| Area | Current boundary | Evidence or work still required |
| --- | --- | --- |
| Compact retention | Automatic database pruning is disabled; the seed retains historical action evidence | Define dependency closure and archive-before-delete rules; prove active outputs, rollback and history-dependent projections survive |
| Storage budget | Logical journal/evidence bound defaults to 20 GiB and stops progress when exhausted | Safe reclamation protocol plus physical DB/WAL/index measurements |
| API compatibility | V2 permits selected current-state reads and bounded historical routes; other mixed/history routes return coverage errors | Route-by-route contract and parity proof before widening the allowlist |
| Seed admission | Offline import/adoption leaves the seed unready until live node validation | New usable seed, exact checkpoint evidence and successful source admission on the intended TN10 node |
| Recovery beyond retained evidence | Reorg across the seed checkpoint or beyond runtime bounds stops for operator action | Tested reseed procedure and sufficient retained source/archive evidence |
| Snapshot/archive operations | Code and fixture tests exist | Recovery drill using representative volumes, independent retained artifacts and unavailable source history |
| Physical clone isolation | AWS/Kubernetes fixtures test checks | Live network, roles, attachment and credential-isolation validation when infrastructure resumes |
| Performance/cost | Queue, RPC, transaction and connection bounds exist | Measure catch-up, lock contention, RSS, WAL, disk growth, query latency and restart time on replacement hardware |
| Current schema upgrades | Public migration checksums and guard inventory are verified; V2 coordination is installed separately | Review interrupted setup and a future explicit upgrade procedure that preserves fences and restores safely |

The proposed 5-second lag, seven-day hot window and two-minute restart targets
remain provisional. Node history availability, database retention and CI artifact
retention are different policies. None substitutes for the others.

## Suggested audit order

1. Ownership, transaction boundaries, reorg/reacceptance and API read consistency.
2. Schema constraints/cascades, seed completeness, decoder identity and replay evidence.
3. Retention feasibility, write amplification, indexes and resource-exhaustion behavior.
4. Build/dependency integrity, database privileges, TLS and clone-adoption trust boundaries.

For resilience, separate retryable transport/database failures from corrupt evidence,
stale ownership and invariant violations. Review whether retries retain exact
progress and remain bounded. Do not treat continuing after invalid canonical state
as availability success.

## Operational boundary

DEV services were intentionally paused pending replacement infrastructure. This
handoff authorizes no provisioning, restart, live adoption, pruning or consumer
cutover. The audit is executable using isolated fixtures. A future restart needs
current source-history and seed checks; old deployment notes do not prove the
old checkpoint or database is still available.

## Functional follow-up checklist (2026-12-10)

Source review and isolated reproductions: [functional audit](functional-20261210.md).
These items supplement the historical baseline above.

- [ ] **High: preserve coverage metadata at the backend boundary.** Incomplete claim history must not replace verified canonical claim state; retain explicit partial coverage on DEV display reads. Owner: kcc20-backend.
- [ ] **Medium: consistent multi-page reads.** Preserve generation/version metadata and prevent mixed-generation wallet balances and other paginated projections. Include concurrent insert, removal and reorder regressions. Owner: kcc20-backend and Markets-indexer API contract.
- [ ] **Active: legacy direct transaction sync.** Durable intake and scanner wake-up are merged. [PRs #68](https://github.com/KASPACOM/Markets-indexer/pull/68), [#69](https://github.com/KASPACOM/Markets-indexer/pull/69) and [#70](https://github.com/KASPACOM/Markets-indexer/pull/70) add direct fetch/persistence before historical catch-up through the V2 writer fence. Completion still requires hosted qualification, merge, explicit format-1 migration and a funded DEV journey. See [activation and limits](../operations/direct-transaction-sync.md).
- [ ] **Legacy sync follow-up: older transaction repair and format-2 serving.** A forced request cannot reconstruct missing older covenant state. Define a bounded repair path and prove direct receipts against format-2 serving banks before enabling that runtime. Keep token-state bootstrap separate from platform trading registration.
- [ ] **Validation: populated contract parity.** Exercise deployment, mint, wallet balances, order placement/fill/cancel, sort/filter combinations and multi-page reads against funded fixtures. Empty endpoint responses are not parity evidence.
