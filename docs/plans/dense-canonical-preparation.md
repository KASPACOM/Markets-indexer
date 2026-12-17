# Dense canonical preparation

The DEV canonical writer stopped at score 639440720. The next accepting block has 15448 accepted transactions across 61 fetched bodies. Its 17475 transaction inclusions occupy about 21.8 MB as RPC JSON. Raising the join cache from 32 to 64 MiB cleared an earlier block but did not solve this case.

## Change

Keep bounded decoding and per-record validation. Stage large transaction bodies and prepared apply steps in temporary files on the existing indexer disk. Resolve one accepted transaction at a time in node order, including available parent outputs. Keep selected-parent continuity and duplicate-acceptance validation unchanged. Normal small preparations retain their in-memory fast path.

Load prepared apply steps into the existing canonical plan in bounded pages inside the same admission transaction as the plan header. Commit only after every page is present. A process death before commit rolls the entire admission back; after commit the existing durable step cursor resumes application. No checkpoint advances until the complete plan passes the existing verification and publication gates. No second database is introduced.

Preparation files are private, unlinked temporary files. File descriptors own cleanup, including process death. A shared disk quota bounds all active preparation files. The process memory and physical disk guards remain enabled. Disk/quota errors preserve the checkpoint and use persistent error backoff rather than retrying at full speed.

Make aggregate byte/metadata preparation failures eligible for smaller-window retry. In spill mode, fetch bytes bound in-flight replies rather than cumulative wire history, and body/reorg preparation uses the bounded coordinate budget. Remove aggregate PostgreSQL plan ceilings that conflict with paged admission; per-row and total-retained-evidence limits remain enforced. Apply `deploy/hetzner/paged-preparation.sql` before deployment. A single-unit failure must retain evidence and report the exhausted resource. Do not silently drop transactions, weaken canonical verification, or widen API completeness.

## Validation and release

Capture the failing node window; exercise more than 15448 accepted transactions with tiny cache/page thresholds, dependency hydration, exact ordering and duplicate suppression. Verify spool cleanup and quota errors. Test admission rollback and restart from a committed paged plan, including reorg and direct-sync reconciliation. Run hosted crawler, database and coordination suites and Copilot review before deployment.

Deploy only the writer changes and its private spool mount. Verify that the exact blocked checkpoint advances, then measure node and durable checkpoint deltas over a sustained interval. Report API readiness and unresolved history separately. Check evidence headroom; general history deletion remains outside this change because dependency-safe retention is unfinished.

## Measured adjacent throughput limit

After the cache-headroom rollout, one completed live plan contained 2,274
ordinary two-input/two-output transactions with declared sig-op count 2, versus
2,243 one-input transactions. The batch predicate admitted only one input with
count 1, so the two-input traffic used scalar persistence. Extend the existing
public-key transfer predicate to nonempty input/output lists inside the unchanged
4 KiB body and 128-step batch limits. Validate every input script and flatten
every parent outpoint into the stored-covenant involvement check. Preserve all
acceptance, pending-dependency, fencing, journal and rollback checks.

Validation must cover mixed one/multiple-input scalar parity, a covenant or
pending dependency on a later input, malformed sig-op metadata, and rollback.
The live recovery override was restored from a one-block ceiling to the existing
16-block adaptive ceiling on December 17; this alone did not establish catch-up.
