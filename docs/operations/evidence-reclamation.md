# Evidence capacity and reclamation delivery

DEV retains relevant protocol history and unknown evidence. Neither a full
logical budget nor an active plan authorizes deleting that evidence. The hard
budget remains enabled. Off-host backups and additional storage costs are deferred.

## Delivery order

1. Export capacity from the canonical database in serving metrics and the
   independent probe. Report direct-node lag without depending on REST ingestion.
2. Verify a local format-2 recovery base by restoring it into an isolated database.
3. Retire completed execution undo in bounded transactions after both serving
   banks and the recovery base cover it. Keep all source steps and acceptance
   evidence until the separate classification/dependency proof permits removal.
4. Classify unrelated evidence using positive proofs. Unknown and required
   ancestry remain pinned. Seven days is a minimum window, not deletion authority.
5. Improve canonical transfer while preserving ordered preimages and publication
   checks. Measure canonical and published catch-up separately.

## Gates

The cleanup transaction must recheck instance/decoder identity, the active plan,
bank progress, recovery base and exact byte accounting under the canonical lock.
Its recovery floor, audit record, deletions and accounting commit together.
An unavailable prerequisite produces a blocked result, not a bypass.

Use one low-priority worker, at most 128 rows or 8 MiB per transaction and a
250 ms lock timeout. Failures yield to ingestion. Never clear ownership, reset
retained-byte accounting, delete public blocks or run routine VACUUM FULL.

Test concurrency, interrupted commits, stale ownership, missing bank progress,
source-unavailable restore and new transaction sync during history catch-up.
Measure reusable database space separately from filesystem free space. A live
canary precedes automatic cleanup; 24-hour stability remains an observation gate.
