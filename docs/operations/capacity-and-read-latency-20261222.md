# Restore capacity visibility and bounded coverage reads

The December 22 audit found canonical intake stopped at its logical evidence cap while disk space remained available. A concurrent DEV recovery raised the cap from 256 to 320 GiB and intake resumed. Preserve that live allowance; this change adds no deletions or relaxed recovery checks.

## Changes

- Export canonical retained bytes and its limit from the serving API, including when serving is not ready.
- Export the same values through the independent database probe before calling the external source. Source failure or termination must not suppress a valid capacity measurement. Database failure clears prior values.
- Alert critically above 90% capacity and when required capacity metrics disappear or the probe stops. Aggregate duplicate API/probe series into one incident. The existing 75% warning remains.
- Index the newest pending identity dependency by blue score. This preserves current coverage semantics while replacing an observed parallel full scan during API admission.

## Validation and deployment

Run probe interruption/source-failure/database-failure tests, the real PostgreSQL partial-index regression, serving metrics tests and promtool alert fixtures. Build the public-table index with CREATE INDEX CONCURRENTLY on canonical and both serving databases, verify pg_index.indisvalid and compare EXPLAIN ANALYZE. The normal migration uses IF NOT EXISTS so later migration installation recognizes the matching prebuilt index. Do not mark unrelated migrations applied.

Deploy the probe independently of writer/API releases, keeping the existing disk guard. Add alerts through Argo after probe metrics exist. Keep the 320 GiB live allowance under observation rather than repeatedly raising it.

## Follow-on gates

Sub-second eligible-to-queryable latency is an unproven target. Serving proof fallback is already being addressed in PRs #214-#216. Avoid duplicate publication changes. After this work, measure bank transfer batching and affected-key projection work, with balances, orders, reorgs and interruption tests before deployment.

Retention remains disabled until dependency-closure, archive/replay and throughput checks prove unrelated rows can be removed safely. The existing worker cannot run with an active canonical plan and has zero recorded reclamation; enabling it blindly is not a storage solution. Preserve all relevant KCC20/protocol history and required evidence, quarantine unknowns, and keep physical reclamation distinct from logical accounting.

Record submission, confirmation eligibility, canonical commit and published-query timestamps separately. Neither a fast HTTP response nor an advancing checkpoint proves sub-second fresh data.
