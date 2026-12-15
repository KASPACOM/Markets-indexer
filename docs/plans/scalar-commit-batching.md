# Bounded scalar commit batching

The DEV writer spends most of its time applying canonical database steps. A
65-second activity sample on 2026-12-15 found repeated fence calls and covenant
writes; block preparation was tens of milliseconds while application took roughly
one second per 16-block window. Existing prefetch already overlaps source work.

Test grouping up to four scalar steps in one transaction. Each step still runs
its original fence, decoder, undo triggers, acceptance checks and exact cursor
update. Stop before the next step once 50 ms has elapsed. This is a soft admission
budget: one step can exceed it and keeps its existing query timeout. Source batch
size, body limits and projection publication do not change.

`SHADOW_SCALAR_BATCH_STEPS=1` is the default and preserves scalar commits. Values
2 through 4 enable grouping in the split runtime. Failed groups roll back before
retrying one scalar step, so an error in a later step does not prevent earlier
valid steps making progress. Direct transaction application remains scalar.

## Gates

- Compare canonical state, acceptance records and journal progress with scalar
  persistence. Test stale epochs, out-of-order work, replay, invalid bounds,
  commit failure rollback and the elapsed-time admission boundary.
- Require hosted verification, independent review and a tested image artifact.
- Run a bounded DEV trial, keeping the previous image and service configuration.
  Compare checkpoint advancement, application timings and repeated public browsing,
  orderbook, quote and spendable-output reads. Use the same URLs and request rate.
- Keep grouping enabled only with improved catch-up and no API error-rate or
  material latency regression. Roll back on recurring errors, stalled progress,
  or trading-read failures. A read-only benchmark does not prove signed fills.
- Record measured results before declaring the optimization successful.
