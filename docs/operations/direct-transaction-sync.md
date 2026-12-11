# Direct transaction sync

The format-1 writer can process a backend-submitted TXID before historical
catch-up. The API keeps its existing authentication, rate limit, bounded request
queue and pending response. Its writer fetches the transaction independently of
historical source preparation and applies it between historical plans.

This restores the legacy `kaspa-covenants` direct-sync behavior through V2's
ownership and publication boundary. It uses the shared decoder and persistence
code. The backend already forwards submitted TXIDs; no backend change is needed.

## Activation after qualification

Use the tested API and writer binaries together. Existing deployments need the
explicit schema upgrade with the writer drained and stopped:

```sh
tn10-shadow-indexer --instance-id "$SHADOW_INSTANCE_ID" migrate-direct-sync
```

Set `SHADOW_SYNC_REST_URL` to the trusted TN10 REST service when starting `run`.
Keep the existing `SHADOW_WRPC_URL`, network and confirmation settings. REST
locates the accepting block; the configured node supplies accepted transaction
bodies. The API reports `syncMode: direct-transaction` when this writer mode is
active and it can observe a published generation.

Keep market verification and recovery checks enabled. A pending response means
that source evidence, a required covenant input, decoding or publication is not
complete. It does not mean that a transaction failed on-chain. Retrying the same
TXID is safe.

## Bounds and recovery

- One independent fetch task and one prepared result slot. Fetches time out after
  eight seconds; an unavailable request does not hold the historical worker.
  Prepared evidence survives long historical plans. Node membership is checked
  again under the writer fence before publication.
- At most 32 input lookups, 1 MiB transaction body and 4 MiB fetched evidence.
  The existing wRPC frame, hydration and decode bounds still apply.
- At most 128 outstanding directly applied transactions. Further direct work
  waits while historical indexing absorbs the existing set.
- Writer turns alternate between direct requests and historical work. Direct
  admission, effects and cursor commit atomically. Failed admission leaves no
  active plan. Projection and publication use the existing recovery path.
- The historical checkpoint stays unchanged. Exact historical replay recognizes
  directly applied effects and preserves later spends.
- A fork above that checkpoint triggers the existing removal/replay machinery
  for the bounded ahead set. Known-invalid state is fenced immediately. Replaced
  transactions, including different TXIDs spending the same input, are reconciled
  before historical plan admission.
- Request expiry cannot erase ahead acceptance obligations. Full backups retain
  them; restoration requires fresh node verification before serving. Compact seed
  export refuses to omit them. Direct evidence is excluded from unrelated-data
  retirement.

## Coverage and rollout limits

Direct sync does not reconstruct missing old token state or certify complete
wallet/history coverage. Parent bodies authenticate inputs; their sibling outputs
are not imported as current UTXOs. A missing semantic covenant parent remains
pending. Already indexed older transactions use the existing published receipt;
repair of an older incomplete transaction remains a separate recovery path.

The opt-in format-2 worker split still needs a transaction-specific serving
contract. This release does not enable direct admission there. Migration refuses
outstanding ahead state until the historical scanner has absorbed it.

Existing format-3 serving banks need the removal-history lookup index before
using the new receipt check. With the serving worker stopped, run its existing
`serving.py migrate` command with the source and both bank DSN environment names.
The command verifies bank identity and holds the canonical builder lock. It adds
the index idempotently without changing acceptance history or readiness. New
banks created by `serving.py seed` include the index. This index upgrade does not
enable direct admission on format 2.

Qualification must include direct deploy/spend during backlog, subsequent replay,
reacceptance, competing spends, source outages and restart before publication.
Hosted tests and synthetic source fixtures are separate from a funded DEV token
journey. No funded journey or deployment is claimed by this document.

## Split canonical workers

Format 2 uses the same bounded node-evidence preparer and decoder, but admits
with `begin_canonical` and completes with `complete_canonical`. Direct admission
keeps the historical checkpoint unchanged and alternates with actual historical
completion or source idle. A preparation timeout does not consume history's turn.

Drain the writer and run `migrate-split-direct-sync` before setting
`SHADOW_SYNC_REST_URL` for `run-split`. The migration is additive and repeatable;
it does not transition formats, reset banks, or remove ahead obligations. Keep
the existing refusal to transition a format-1 database with outstanding ahead
transactions. Give the canonical API role SELECT on
`shadow_v2.direct_publications` and `shadow_v2.completions` as well as its existing
acceptance, block, deferred-decode, control and serving reads.

The split writer stores a bounded immutable action snapshot with the direct
transaction's atomic decode effects. POST `/tx/{txid}/sync` and GET `/tx/{txid}`
can read that transaction-scoped serving view only after its exact canonical
completion, with a recent node-membership proof in the current reorg epoch and
unrevoked acceptance evidence. The response identifies `accepted-transaction`
verification and does not certify balances, current UTXOs, market readiness or
historical completeness. Full bank replay remains independently ordered and
verified. Transaction reads do not wait for unrelated bank backlog.

Publications survive historical absorption, separately from the 128-transaction
ahead ledger. They are capped at 1,024 receipts, 256 KiB each and 64 MiB total.
Capacity pressure evicts absorbed snapshots before admitting another receipt.
Reorg invalidation revokes reads before removal, and source verification failure
keeps publication fenced even when a historical checkpoint is recent.

For rollback, disable the direct REST configuration and restore the previous
writer/API image together. Keep the additive schema and all outstanding ahead
obligations. A writer that cannot reconcile outstanding ahead work must remain
stopped until a compatible writer resumes it; never drop the ledger or claim
that an older split binary can safely process those transactions.
