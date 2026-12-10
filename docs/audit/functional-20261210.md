# Markets V2 functional compatibility audit

Date: 2026-12-10. Scope: a small review of legacy API behavior, V2 adaptations, and backend consumers. The known catch-up incident is excluded from the findings below at the user's request. This is not a full security audit or an end-to-end trading certification.

Reviewed source:

- Markets-indexer develop: `37e95f2ca4b61d6b4da4772801fbfd0991197d3c`.
- kcc20-backend develop: `07abb673d1b1eb02d466925d24df8a10ad74f852`.
- Live Markets API/writer image revision observed: `95cf681b106e251860a143389cd9642019cc6790`. Live probes therefore describe that deployed revision, not the latest source.

## Findings to fix

### F1. Incomplete indexer responses lose their coverage status at the backend boundary

Priority: high for canonical claim reconciliation; medium for display-only wallet reads. Confirmed by source and an executed isolated reproduction. This was previously identified in the migration audit and remains present at the reviewed backend revision.

V2's DEV override returns usable partial data with `x-indexer-coverage: incomplete`, `x-indexer-read-mode: dev-incomplete`, and `cache-control: no-store`. The backend's shared `IndexerRepository.get()` returns only `response.data`. Callers cannot distinguish a complete empty result from an incomplete empty result using this interface.

The claim-history adapter validates page shape, revision, totals, and content commitment, but receives no coverage information. The reproduction passed an HTTP 200 response carrying incomplete headers through the actual repository and claim adapter. The adapter returned a valid empty event history. The canonical claim-state service consumes that history to rebuild and persist state. No persistence was invoked in the reproduction, and no live claim-state corruption is established.

Fix: retain coverage metadata in the repository contract. Require controller/token completeness before authoritative claim reconciliation and preserve the last verified projection when evidence is incomplete. Keep the approved DEV partial-read behavior for display flows, but expose its status. Do not solve this by disabling market verification or blocking every DEV read.

Acceptance test: a stable, correctly shaped `total: 0` response with incomplete coverage must not overwrite previously verified claim state. A complete empty result must remain valid.

Sources: [V2 coverage headers](https://github.com/KASPACOM/Markets-indexer/blob/37e95f2ca4b61d6b4da4772801fbfd0991197d3c/crates/tn12-indexer-api/src/shadow.rs#L312), [backend response boundary](https://github.com/KASPACOM/kcc20-backend/blob/07abb673d1b1eb02d466925d24df8a10ad74f852/src/modules/backend/trading/repositories/indexer.repository.ts#L120), [claim-history reader](https://github.com/KASPACOM/kcc20-backend/blob/07abb673d1b1eb02d466925d24df8a10ad74f852/src/modules/backend/migrations/services/canonical-claim-event-adapter.ts#L197), [state persistence](https://github.com/KASPACOM/kcc20-backend/blob/07abb673d1b1eb02d466925d24df8a10ad74f852/src/modules/backend/migrations/services/migration-canonical-claim-state.service.ts#L221).

### F2. Multi-page reads can combine different published generations

Priority: medium. Confirmed with the actual backend pagination implementation against a synthetic changing-state fixture. Not established as a regression introduced by V2, and no live wallet corruption is claimed.

V2 fences each individual request and supplies `x-shadow-generation`. `getAllPages()` uses offset pagination and ignores that header. The wallet balance path calls this helper. The database sorts balances by amount, so transfers or new holdings can move rows between pages.

Executed example: generation 10 contains `[A,B,C]`; after page one returns `[A,B]`, generation 11 contains `[X,A,B,C]`. The backend returns `[A,B,B,C]`, duplicating B and missing X without detecting the generation change.

Fix: make a multi-page read use a stable snapshot/version contract. As an initial safeguard, preserve the generation header and restart the entire read with a bounded retry when it changes. Under frequent publications, a pinned snapshot or scope-specific version is preferable to repeated retries. Deduplication alone cannot recover omitted rows.

Acceptance test: concurrent inserts, removals, and balance reordering between pages must produce one consistent result or an explicit retryable failure, never silently mixed pages.

Sources: [pagination helper](https://github.com/KASPACOM/kcc20-backend/blob/07abb673d1b1eb02d466925d24df8a10ad74f852/src/modules/backend/trading/repositories/indexer.repository.ts#L197), [wallet balance caller](https://github.com/KASPACOM/kcc20-backend/blob/07abb673d1b1eb02d466925d24df8a10ad74f852/src/modules/backend/trading/services/trading.service.ts#L7362), [balance SQL ordering](https://github.com/KASPACOM/Markets-indexer/blob/37e95f2ca4b61d6b4da4772801fbfd0991197d3c/crates/tn12-indexer-db/src/repo.rs#L12247).

## Known sync gap, retained separately

`POST /tx/{txid}/sync` in V2 returns a receipt describing canonical-feed progress. It does not enqueue or ingest a transaction; `force=true` is rejected. Some backend recovery callers immediately re-read state after calling it, and one logs “Synced” without checking whether the receipt is pending. This is the already-discussed behavior mismatch, not a newly discovered finding.

Implement any expedited path through the fenced canonical writer with acceptance/evidence validation. Update callers to distinguish requested, pending, and indexed states. A second independent writer would undermine the recovery guarantees.

Sources: [V2 sync implementation](https://github.com/KASPACOM/Markets-indexer/blob/37e95f2ca4b61d6b4da4772801fbfd0991197d3c/crates/tn12-indexer-api/src/shadow.rs#L397), [backend sync caller](https://github.com/KASPACOM/kcc20-backend/blob/07abb673d1b1eb02d466925d24df8a10ad74f852/src/modules/backend/trading/services/trading.service.ts#L3691).

## Coverage checked

| Area | Result | Limit |
|---|---|---|
| Token summary, wallet balances, token activity | Live GET samples returned 200 and populated data | Responses explicitly marked incomplete; no balance reconciliation performed |
| Discovery, candles, orderbook | Sample requests returned 200 | Empty results do not prove populated-market parity |
| Quote | Returned structured no-matching-order result | No funded trade tested |
| Transaction settlement status | Sample returned 200 with decoded actions | No new transaction submitted |
| Sort/filter and pagination routes | Query structures and legacy handlers remain present | Exhaustive sort/filter combinations and SQL query-plan performance not tested |
| Snapshot claim history | Current backend handling reproduced | No live migration changed |
| Legacy payment routes | V2 route/method fencing excludes them | Intentional scope restriction; not proven to block a current KCC20 backend journey |
| Seeded versus fresh-DEV coverage | Different allowlists remain explicit | DEV successes do not establish production seed API parity |

## Evidence and execution

- `probes.json`: ten read-only live GET responses, including coverage and generation headers.
- `reproduce.cjs`: transpiles the pinned backend TypeScript and executes its actual repository, queue, and claim adapter with mock HTTP responses. Existing local TypeScript/Nest/RxJS dependencies are used; application services and databases are not started.
- `reproduction-results.txt`: both reproductions completed successfully, process exit 0.
- Run: `node /root/work/markets-parity-evidence-20261210/reproduce.cjs`.

No code fix, CI run, merge, deployment, restart, transaction submission, or database mutation was performed for this audit. Source worktrees remain unchanged. The next implementation scope is the known sync behavior plus F1 and F2, each with regression tests; full funded deployment/mint/trading parity remains a separate validation gate.
