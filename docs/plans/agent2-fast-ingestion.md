# Agent 2: relevance filtering and failure-isolated ingestion

## Baseline and ownership

The provisional baseline is `73903e0be7583343f34334d917e7a47bb987c9d1`.
Agent 1 must qualify it and supply the verified seed, anchor and fixture bundle.
Agent 2 owns code and isolated replay. Agent 1 owns migration, deployment and
platform routing. Agent 3 payload identifiers are optional and are not an
admission requirement. No reset, live migration or deletion is authorized here.

## Implementation sequence

1. Keep a filter-disabled reference path and measure identical ordered plans.
2. Admit only proven standard, unrelated transfers to a bounded fast batch.
   Recheck native bindings, supported scripts, stored outpoints, pending
   dependencies and acceptance under the canonical writer fence. Ambiguity
   falls back to full processing. Keep every acceptance and recovery cursor.
3. Keep missing identities durable before advancing observation. Preserve
   dependent order, independent progress and existing incomplete API responses.
4. Instrument fetching, classification, application and publication. Decode and
   undo timing require instrumentation inside the existing persistence boundary;
   whole-step timing must not be reported as either one independently.
5. Qualify repair scheduling and evidence compaction separately. Retain funding
   bodies until future-spend and archive/replay closure tests pass. Do not enable
   deletion merely because the filter classified a transaction as unrelated.

## Acceptance

Compare full-decoding and filtered state at identical checkpoints, including
balances, orders, fees, undo, missing dependencies, duplicate delivery, reorgs,
restart and unmarked/unregistered protocol transactions. All changes must retain
the seed's coverage limitations. Two seconds is an objective, never a transaction
expiry or a reason to discard work.

Measure p95/p99 from independently observed node acceptance to the expected public
balance/order result. Report unresolved and never-visible transactions separately,
without dropping them from the denominator. Record query/poll timing uncertainty.
Run representative traffic and 1.5x observed-peak replay for 60 minutes, repeat
with repair, cleanup and API load, then observe live operation for 24 hours.

Record code, exact-head CI, deployment, correctness, performance and storage
qualification independently. Fixture success does not qualify live latency.
