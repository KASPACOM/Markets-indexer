# Database structure and review guide

This guide describes implementation commit
`ca266c8775d3909e151f2a05c790ae57cb8672d0`. It is a map for the auditor, not a
replacement schema or a claim that the listed invariants have been independently audited.

## Two schema layers

The `public` schema retains the imported covenant/KCC20 model and its 149 ordered
[SQLx migrations](../../crates/tn12-indexer-db/migrations). V2 adds the separate
[`shadow_v2` coordination schema](../../crates/tn12-indexer-db/shadow-migrations/001_coordination.sql).
Do not infer the final public schema from the first migration alone: later
migrations change identities, indexes, projections and recovery state.

[Initialization](../../crates/tn12-indexer-db/src/shadow.rs) requires an empty
dedicated database, applies public migrations, then installs V2 coordination and
write guards. Normal startup verifies migration checksums rather than migrating
implicitly. Physical clone adoption has a separate guarded path.
Review interrupted initialization and explicit future upgrades as well as clean setup.

## Public data families

| Family | Representative tables | Review concern |
| --- | --- | --- |
| Chain evidence | `blocks`, `historical_acceptance_maps`, `canonical_block_replacements` | Acceptance versus inclusion, historical evidence and dependency closure |
| Covenant identity/state | `covenants`, `covenant_utxos`, `covenant_actions` | Outpoint identity, active/spent transitions, amount representation and rollback |
| Read models | `kcc20_holders`, `kcc20_owner_orders`, `kcc20_owner_portfolio_assets`, market/activity projections | Rebuild equivalence, dirty queues, history-dependent totals and indexes |
| Imported progress/recovery | `indexer_state`, `wrpc_recovery_snapshots`, `tn10_live_recovery_plans`, `indexer_deferred_decodes` | Pending work at adoption and interaction with V2 ownership |
| Other retained application state | API payment and snapshot-claim tables | Seed completeness and restricted V2 API surface |

This is a navigation map, not an exhaustive table inventory. Materialize all
migrations in a disposable database for the final constraints, triggers and indexes.
The source model uses `(txid, vout)` for covenant output identity. Network isolation
is at the dedicated database/instance level; it is not a shared multi-network table design.

## V2 coordination tables

| Table | Responsibility |
| --- | --- |
| `identity` | Singleton network, instance UUID and format version |
| `control` | Permanent epoch/owner, active and completed plan pointers, revision, readiness, checkpoint, seed coverage and retained-byte budget |
| `plans` | Base/target hashes, target score, stored required consumers, ordered-step count, cursor, seal and completion status |
| `steps` | Ordered apply/remove/anchor evidence, keyed by plan and ordinal |
| `consumers` | Completion tied to plan, consumer, cursor, target hash, revision and epoch |
| `journal` | Durable coordination events and exact progress |
| `undo` | Before/after row evidence retained with mutations |
| `acceptance_events` | Append-only accepted/removed events, separate from output identity |
| `guarded_tables` | Inventory of guarded public tables |

## Invariants to challenge

| Invariant | Implementation and existing regression |
| --- | --- |
| Ownership epochs are never reused; takeover preserves unfinished or sealed plans | SQL `acquire`; coordination tests for concurrent acquisition and sealed takeover |
| Stale epochs and wrong plan IDs cannot mutate state | SQL `fence`, public-table statement/row guards; stale-owner and missing-fence tests |
| State effects, undo and cursor progress commit or roll back together | [apply_shadow_step](../../crates/tn12-indexer-db/src/persist/shadow.rs); effect/undo/cursor and disconnect tests |
| Plan identity and required consumers cannot be replaced during recovery | SQL `begin_plan`, `plan_identity`, `consumer_done`, `publish`; invalid-consumer and changed-revision tests |
| Sealing prevents more writes; release advances readiness/checkpoint and clears the active plan | SQL `publish`, `release`; unpublished-release and second-cycle tests |
| APIs cannot mix pre-recovery and intermediate state across pooled queries | [API fence](../../crates/tn12-indexer-api/src/shadow.rs); two-connection read-lock and API admission/deadline tests |
| Seed import cannot silently omit active outputs or relabel incompatible state | [snapshot tests](../../scripts/shadow-v2/test_snapshot.py); omission, identity and checksum rejection |
| Replay preserves evidence and validates exact completion | [archive tests](../../scripts/shadow-v2/test_archive.py) and [Rust replay tests](../../crates/tn12-indexer-cli/tests/shadow_replay.rs) |

SQL functions and triggers are in [001_coordination.sql](../../crates/tn12-indexer-db/shadow-migrations/001_coordination.sql).
Coordination regressions are in [test_coordination.py](../../scripts/shadow-v2/test_coordination.py).
Review SQL permissions and direct-table access too; session epoch settings are not
an authentication boundary against a malicious database administrator.

## Retention and performance boundaries

There is no automatic seven-day database pruning. All active indexed outputs must
survive regardless of age. The logical seed contract only permits `current-closure`
for `blocks` and `covenant_utxos`; other public tables require full retention and
independent digest verification. Historical actions feed some projection totals.

The V2 default retained-evidence budget is 20 GiB. It accounts for logical records,
not total PostgreSQL storage, indexes, WAL or filesystem consumption. Exhaustion
stops progress; archive export does not automatically delete rows or replenish
that budget. Review a future deletion protocol against completed plans, undo
horizons, replay dependencies and verifiable archive receipts before enabling it.

Audit foreign-key cascades before proposing history deletion: removing a block
must not accidentally remove an active output or its covenant evidence. Review
index redundancy, JSONB/preimage growth, trigger write amplification, vacuum and
migration lock behavior. Synthetic data can expose correctness and query-plan
issues; hardware sizing and sustained throughput require representative workloads.

## Evidence-budget exhaustion procedure

This is an operator procedure for a reviewed, dedicated V2 database. Audit tests
exercise it only on disposable databases. It is not permission to change DEV.

1. Stop the V2 writer and retain its error, instance identity, active plan, cursor,
   checkpoint, revision, retained bytes and configured maximum. Use
   `tn10-shadow-indexer status` and the read-only query below. Do not reset counters,
   mark readiness manually or delete plan/undo/evidence rows.
2. Distinguish the logical budget CHECK failure from a disk/WAL capacity failure,
   an oversized row/plan, and unrelated constraint violations. Increasing the
   total budget cannot resolve the latter cases. Check physical free space and
   restore capacity separately; logical headroom does not reserve disk space.
3. If an operator approves more capacity, set an explicit larger maximum using
   the guarded transaction below. The writer must remain stopped. Preserve the
   epoch, cursor, revision, checkpoint and evidence. If capacity is unavailable,
   stay paused; preparing a verified replacement seed is a separate operation.
4. Restart the pinned writer only after operational approval. A takeover must
   respect the existing lease and resume the same active plan. Verify that no
   partial failed batch committed, projections finish, and readiness returns only
   through normal seal/release. If plan creation failed before there was an active
   plan, retry from the unchanged committed checkpoint instead.

Read-only inspection, using an operator-supplied DSN:

```sql
SELECT i.network, i.instance_id, c.epoch, c.active_plan, c.completed_plan,
       c.revision, c.ready, c.checkpoint_score,
       encode(c.checkpoint_hash, 'hex') AS checkpoint_hash,
       c.retained_bytes, c.max_retained_bytes,
       c.max_retained_bytes - c.retained_bytes AS logical_headroom_bytes,
       p.cursor, p.step_count, p.status,
       pg_database_size(current_database()) AS database_bytes
FROM shadow_v2.control c
JOIN shadow_v2.identity i USING (singleton)
LEFT JOIN shadow_v2.plans p ON p.id = c.active_plan;
```

In `psql`, supply `expected_instance_id`, `expected_max_bytes` and
`approved_max_bytes` explicitly; there is no recommended production value.
Run with `ON_ERROR_STOP=1`. Exactly one updated row is required. Zero rows means
the identity or previous limit changed: roll back and re-inspect.

```sql
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';
SELECT singleton FROM shadow_v2.control FOR UPDATE;
UPDATE shadow_v2.control c
SET max_retained_bytes = :'approved_max_bytes'::bigint
FROM shadow_v2.identity i
WHERE i.singleton = c.singleton
  AND i.instance_id = :'expected_instance_id'::uuid
  AND c.max_retained_bytes = :'expected_max_bytes'::bigint
  AND :'approved_max_bytes'::bigint > c.max_retained_bytes
RETURNING c.max_retained_bytes, c.retained_bytes, c.active_plan, c.revision;
-- COMMIT only after the returned row matches the reviewed instance and limit.
-- Otherwise ROLLBACK. No readiness, evidence or progress fields are changed.
```

Archive export alone does not reclaim the retained-byte budget. A tested deletion
and accounting protocol is still unfinished. Valid canonical rollback may remove
outputs created on a removed path; that is distinct from age-based retention,
which must preserve every currently active output and its required evidence.
