# Markets DEV selective retention

Scope: Markets DEV only. KRC721 migration, node retention and trading import are
separate work. Keep every KCC20/protocol/contract transaction and its required
ancestry, including transactions for tokens never registered for trading.

## Policy

- Relevant transactions and their required inputs, outputs, scripts, payloads,
  acceptance/order evidence and dependencies have no age expiry.
- Unknown transactions stay retained. Missing parents, unsupported decoding or
  missing classification evidence never mean unrelated.
- Proven unrelated bodies have a seven-day minimum recovery window. Age alone
  does not authorize removal. Use both accepted-chain time and processing time;
  newly repaired or backfilled work must not immediately expire.
- Undo and per-step execution journals are temporary recovery data, even when
  the underlying protocol transaction is permanently retained. Retire only after
  a verified base snapshot and consumer/recovery watermarks permit it.
- Compact classification proofs, dependency pins and recovery boundaries are
  separate from full raw bodies. Keep the proofs needed to audit removal.

## Why the current timer remains disabled

On December 18 the canonical database was about 152 GiB, including 75 GiB of
steps, 46 GiB of undo and 15 GiB of acceptance/journal records. No records had
been retired. A page sample of 1,393 apply records had 1,210 missing previous
output scripts; only 46 passed the old transport classifier. These samples do
not establish whole-database reclaimable bytes.

The existing timer deletes only a subset of steps and block-only undo. It does
not compact all journals or acceptance records. Its idle-owner requirement is
also unsuitable as the sole scheduling mechanism under continuous ingestion.
Public block deletion can cascade into protocol tables. Do not enable this timer
or delete public blocks as a shortcut.

## Worker design

Start with one low-priority worker, separate from canonical ingestion. Bound
records, bytes, database query time and total pass duration. Yield under writer
or API pressure. Never add RPC calls to the canonical commit transaction.

Ingestion immediately records known protocol relevance. The worker classifies
remaining records against a pinned decoder/policy version and committed evidence.
Use states `relevant`, `dependency_pinned`, `unknown`, `unrelated_candidate` and
`retirable`. A candidate is not permission to delete.

Keep evidence hashes and precise reasons for classification. Persist per-outpoint
provenance and reverse dependency edges; recursively pin ancestors required to
interpret protocol transactions. An old ordinary unspent output can fund a new
protocol transaction: preserve authenticated output facts needed by future spends,
without assuming its entire raw transaction must stay forever. Prove what facts
suffice for every supported decoder before retiring its raw body.

Classification certificates bind transaction identity, decoder/policy, evidence
and dependency revision, not just a transaction's apparent script shape. Replay,
repair, reorgs and decoder changes must invalidate or revisit affected certificates.
Relevant/dependency records cannot be automatically demoted by an age-based pass.

Before deletion, under the canonical fence, recheck classification and dependency
revision, pending repairs, active outputs, supported recovery horizon and both
serving-bank cursors. Atomically record the recovery floor with retirement. A
concurrent dependency discovery must pin the evidence or make retirement abort.

## Recovery and physical storage

First establish a verified base snapshot plus sufficient ordered retained deltas
for recovery without old node history. The current archive format expects full
ordered steps; changing that contract requires versioned compact replay records
and restore tests. Archiving all unrelated chain traffic forever is not the goal.

Keep permanent protocol evidence separate from time-bounded operational storage.
Evaluate partitioning the latter after the reference inventory. Measure WAL,
indexes and actual reusable/filesystem space. Ordinary deletion and VACUUM often
make space reusable without shrinking files; do not run VACUUM FULL on live tables
as routine maintenance. Keep emergency disk guards while adding growth forecasts.

## Planned first implementation: report only

This design PR does not add the audit tool. The implementation is in
[PR #170](https://github.com/KASPACOM/Markets-indexer/pull/170), with regression
tests and CI integration in
[PR #171](https://github.com/KASPACOM/Markets-indexer/pull/171). Rollout gate 1
requires those follow-up changes to be available and validated.

The proposed `classification_report.py` performs a bounded, repeatable-read, READ ONLY scan
with no ownership lock, schema changes, RPC requests or deletes. It reports
record categories, reasons, logical evidence bytes and a continuation cursor.
It does not certify dependency closure, infer physical savings or populate a
persistent classification registry. Every reported candidate remains ineligible
for deletion. This allows auditing real data before implementing mutation paths.

## Bounded parent inspection (report-only follow-up)

The `--resolve-parents` option resolves missing previous-output scripts from
retained accepted receipts and apply evidence. It uses existing indexes, checks
that the parent plan completed, rejects later removals, and checks transaction,
accepting-block and output identities. Conflicting scripts remain unknown.
Explicit parent contract bindings mark the child relevant. Only an in-memory
copy is hydrated; stored evidence is unchanged.

Each pass allows at most 64 parent lookups. Parent bodies share the report's
8 MiB default total byte budget and 1 MiB per-body ceiling. The 10-second default
pass budget is soft and checked before work admission; an admitted lookup can
extend it, with each SQL statement limited to 2 seconds. No RPC calls or background jobs are added.
Keep `classification_parents.py` beside `classification_report.py` when copying
the report outside the repository.

Ordinary version-0/1 coinbase outputs can become candidates after acceptance and
plain-script checks. Native version-1 transfers remain unknown. Parent receipt
matching does not recompute consensus transaction IDs or establish full ancestry
and reverse dependencies. Candidates still authorize no deletion.

A read-only DEV comparison on 2026-12-18 sampled five ranges of 256 records:
86 relevant records remained relevant, 606 unknown records became candidates,
and 588 remained unknown. The report resolved 256 parent inputs; each page took
0.038–0.110 seconds. These samples do not establish whole-database coverage or
physical space savings. Missing parents and exhausted lookup budgets still
produce unknown classifications.

## Rollout gates

1. Review live report samples and inventory every dependency/referrer.
2. Implement versioned classification certificates, reverse dependencies and
   compact authenticated parent-output retention; test concurrent pinning.
3. Prove relevant transaction/history parity, reorgs, pending repairs, restart
   mid-pass and source-unavailable restore on an isolated copy.
4. Exercise deletion in a copy; measure space reuse, WAL and API/write latency.
5. Enable bounded live cleanup only after those gates pass. Keep classification
   running independently; a cleanup failure must not stop ordinary ingestion.
