# Bounded plain-transfer catch-up

Dense TN10 windows contain thousands of version-zero transfers to standard public-key outputs. The shadow writer currently runs every transfer through scalar covenant persistence. Live samples show roughly 100-150 transactions per second, with checkpoint lag increasing while the node advances.

Add a bounded consecutive-step path for transactions proved to have no covenant effects. Retain all durable transaction evidence, acceptance events and per-ordinal journal progress. Under the existing writer fence, require strict standard transaction shapes, an existing matching canonical accepting block, no stored covenant inputs or transaction effects, no pending decoder dependencies, and the existing batched acceptance checks. Uncertain candidates use scalar persistence. Database errors remain errors.

Process at most 128 steps and 512 KiB of candidate evidence per attempt. Commit the acceptance records and exact progress together. Recovery, current-import and anchor steps stay on their existing paths. No schema migration, checkpoint reset, data exclusion or relaxed API fence is part of this change.

Validation compares scalar and optimized results and tests malformed evidence, covenant spends, pending dependencies, acceptance conflicts, rollback, replay, reorg and bounds on PostgreSQL 15/16. Measure catch-up against the live node after deployment; an advancing checkpoint alone is not success.
