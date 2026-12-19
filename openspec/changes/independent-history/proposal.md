> Historical proposal: the read-count bounds below were superseded by
> [history evidence pages](../history-evidence-pages/proposal.md). Current runtime
> limits and scheduling are documented in
> [operations](../../../docs/operations/independent-history.md).

# Independent historical repair in the canonical database

Upgrade markets-repair on the existing DEV host and database. History owns job
preparation and evidence only. The canonical writer owns all balances, orders,
UTXOs, acceptance and publication. Current sequential catch-up and reorgs remain
ordered; this does not create a live-ahead history lane.

Jobs are keyed by retained obligation sequence and decoder revision. A bounded,
leased queue preserves missing evidence and allows unrelated work to proceed.
Keep existing pending repairs and import their attempts. Qualified source data
may supply ordinary funding parents, but cannot create acceptance or current
parent outputs. Unsupported, oversized or conflicting corrections require an
individual operator decision.

A small repair's admission, effects, undo, completion and receipt commit in one
transaction. Failed/uncertain commits reconcile the receipt before retrying.
No repair may leave a new unfinished canonical plan. Recheck affected records
and acceptance, not unrelated checkpoint revisions. Retain all source fences.

Limit preparation to two connections/tasks, the existing 2 CPUs and 1 GiB RAM,
and 1 GiB additional retained evidence. Automatic repair is one retained child,
at most 32 affected outpoints and 32 parents, within 2 MiB proof bytes. Prioritize
live and direct-sync work; admit at most one repair per second after ten source
windows or source idle. Pause on source lag above five seconds or live freshness
p95 above two seconds, requiring 60 healthy seconds before resuming. Scheduling
never cancels an otherwise successful commit.

Use a restricted history role, read-only /health/history, progress/capacity
metrics, and operator inspect/retry commands. Queue completion never certifies
all history. Expected missing evidence remains explicitly unverified.

Roll out additive schema, preparation-only mode, then small repairs after current
catch-up and exact-head CI/review. Disable new admission/worker for rollback;
retain all jobs, receipts and corrected state. Test crashes, lost commit replies,
reorgs, newer spends, missing evidence, resource caps, permissions and concurrent
live/direct-sync work. Qualification requires live p95 below two seconds (spikes
no higher than three), historical progress, bounded 2x burst behavior, and 24
continuous clean hours. Known unavailable history stays disclosed.
