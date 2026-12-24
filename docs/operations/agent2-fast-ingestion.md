# Agent 2: isolated qualification handoff

## Version and activation

The provisional base is `73903e0be7583343f34334d917e7a47bb987c9d1`, not
current develop. Agent 1 must qualify the base and publish a verified fixture
bundle before live comparison. Keep that reference image unchanged.

Build the candidate from the combined code/test head, recording its commit and
image digest. Decoder identity remains the existing `decoder-compatibility.txt`
pin. Existing shadow databases need the additive
`shadow-migrations/003_identity_repair_schedule.sql` upgrade; it changes only
`shadow_v2` coordination state, never public canonical tables.

Set `SHADOW_RELEVANCE_FILTER=true` only on the candidate. Unset it or set it to
`false` on the reference. The default is disabled. Normal recognition remains
the fallback for unknown, unsupported, marked, unmarked and potentially relevant
transactions. The fast path never depends on platform registration or TX-sync.

Classification reads immutable steps before taking the writer fence. Admission
then checks acceptance, stored domain involvement, pending dependencies and
authenticated parent output facts under the existing writer lock. Earlier
outputs in the batch are available to later transactions. Missing parent proof
forces scalar processing. There is no negative membership cache.

When filtering is enabled, scalar fallback also prepares one step's reveal
classification on a blocking worker before acquiring either writer lock. It
retains parser errors until existing dependency and opaque-routing checks actually
need that input. The fenced transaction checks the exact durable evidence before
using results; takeover and canonical ordering checks remain unchanged. Steps
over 4 MiB or 4,096 inputs use the unchanged scalar path. The filter-disabled
reference never enters this preparation path.

The batch retains every original body, acceptance receipt, cursor and journal
entry. It skips domain processing only for proven unrelated transfers. Evidence
retirement remains disabled pending future-spend and archive closure proof.

## Independent retained-evidence repair

Run the candidate live writer with `--repair-candidates 0` and start a separate
`repair-run --wrpc-url ... --poll-ms 60000 --candidates 16` process using the same
candidate identity and decoder pin. Database URLs stay in protected environment
files. Agent 1 owns migration, process installation, credentials and deployment.
The original opt-in inline repair path remains available and does not require
the new scheduling table. Do not run both repair modes together.

The worker previews at most 32 mature candidates per pass and admits at most one
repair. Preview has a three-second resource bound; an admitted canonical plan is
not cancelled by that preview bound. Independent preparation cannot advance the
canonical cursor or clear incomplete coverage. Application still uses the shared
exclusive canonical plan and can delay ingestion while admitted work completes;
latency under concurrent repair remains a qualification gate.

Scheduling writes only `shadow_v2.identity_repair_schedule`. Its key binds the
deferred sequence, transaction, block and exact retained evidence. Public rows,
canonical deltas and completeness remain unchanged by scheduling. A due claim is
persisted before admission. Failures or process death retain evidence and a retry
delay of 60 seconds through one hour. Automatic attempts stop after 12 attempts
for a decoder revision; a changed revision rearms that budget. Exhausted rows
remain pending and require investigation or an explicit repair, never removal.

`pruned_at_ms` and `shadow_repair:pruned_evidence:*` distinguish locally retired
canonical parent evidence from an ordinary missing dependency. A usable retained
canonical parent takes precedence over an older retired acceptance. Pruned rows
are excluded from automatic retry. Restore authenticated evidence and use the
existing explicit `repair-funding` procedure after draining its writer; do not
clear semantic completeness or fabricate ancestry to make a row retryable.
The scheduler does not fetch pruned history or compact evidence.

## Paired replay

Agent 1 supplies two stopped, isolated database restores with matching source
state, identity, decoder and checkpoint. The tool refuses identical database
targets, active ownership, mismatched snapshots and previously replayed input.
The comparison role needs read access to `pg_control_system()` for target
identity checks. The runtime binary retains its existing writer permissions.

Provide `REFERENCE_DATABASE_URL` and `CANDIDATE_DATABASE_URL` through secret
environment files. Do not put credentials in command arguments or reports.
The fixture JSON contains deterministic SELECT queries named `balances`,
`orders`, `fees` and `utxos`, plus queries for every other preserved protocol
family. Deferred raw evidence, acceptance and seed coverage are always compared.

```bash
python3 scripts/performance/replay_compare.py \
  --archive "$FIXTURE_ARCHIVE" --queries "$FIXTURE_QUERIES" \
  --reference-binary "$REFERENCE_BINARY" --candidate-binary "$CANDIDATE_BINARY" \
  --decoder-revision "$DECODER_REVISION"
```

Replay elapsed time is not node-acceptance latency. Confirm the candidate logs
show nonzero `unrelated` admissions before attributing a speed change to filtering.
Test large parent bodies as well as many small transfers: SQL byte accounting
still has serialization cost even when returned JSON is bounded.

## Measurement and remaining gates

With `RUST_LOG=info`, stage logs report source fetch/preparation,
`plan_ingestion_total`, and projection. `plan_ingestion_total` is the one
mode-comparable wall-clock measure: it deliberately includes the filtered
pre-fence path where one exists plus fenced database work. Debug logs report
`plain_classification`, `protocol_preparation` (`fetch_us` and pure reveal
`decode_us`), per-window `ingestion_window_total`, fenced full application,
and `canonical_revert_effects_total`.

The last timer measures the actual revert operation. PostgreSQL executes undo
triggers inside its SQL statements, so it is **not** a trigger-only undo
measurement. Likewise, fenced full application includes state-dependent decode,
SQL, trigger work, and commit; only pre-fence reveal parsing is currently an
independent decode measure. Do not subtract or relabel these wall clocks to
claim a standalone database-application or trigger-undo duration. A deeper
decoder/application seam plus server-side statement instrumentation is required
for that attribution.

Use `storage_sample.py` with the isolated target's `SHADOW_DATABASE_URL` for
database/table/index bytes, cluster WAL and lock waiters. Measure filesystem
headroom separately. WAL counters require an isolated cluster or attribution to
other cluster activity, and reset detection.

`visibility_report.py` consumes node acceptance and verified public query
observations from one monotonic clock domain. Its module documentation defines
the JSONL input. Missing transactions stay in the denominator; a late result
remains valid. The queue endpoint check alone does not establish sustained load.

Outstanding qualification: Agent 1's seed and fixtures; mixed funded protocol
replay; independent decoding/application/undo timings; 60-minute representative
and 1.5x peak runs; cleanup/repair/API contention; and 24-hour live operation.
No live throughput or p95 claim follows from these synthetic tests.

Further implementation remains for state-dependent decoding seams, complete
decode/application/undo measurements and safe evidence compaction. Existing
missing-identity deferral and coverage fences are preserved. Independent repair
scheduling does not establish nonblocking canonical application or live p95.

### Evidence compaction assessment (captured code only)

Do not retire evidence from a live database on the basis of these measurements.
The captured code preserves raw bodies, accepted receipts, deferred rows,
acceptance events, cursor/journal state, and shadow undo through reorg and repair
paths. Safe compaction needs a retained-proof policy that demonstrates all of:

1. a verified seed/archive boundary and history floor for every retained family;
2. no future spend, reorg, parent-authentication, or funding-repair path can
   require the candidate evidence;
3. a durable replacement proof with the exact accepted transaction, block, and
   evidence identity (not a payload, registration, or TX-sync hint);
4. matching canonical deltas, public coverage, deferred evidence, and recovery
   results across filtered and filter-disabled reference replays; and
5. a fenced, resumable retirement journal with an explicit restore procedure.

None of those live prerequisites is proven by the captured source or synthetic
tests. Evidence retirement therefore remains disabled; this work performs no
deletion or database change.

## Rollback

Agent 1 stops the candidate writer, preserves its database and pending plan,
then restarts the same candidate image with `SHADOW_RELEVANCE_FILTER=false`.
Stop the separate repair worker before changing either mode or image; preserve
its schedule and resume any admitted canonical plan before another repair.
Existing scalar replay resumes the identical plan format. No data rewrite or
database reset is needed. Returning to another image requires Agent 1 to verify
its schema/decoder compatibility; never infer that from the filter switch.

Code and test branches are separate from the proposal. Record exact-head CI,
deployment, correctness, latency and storage results independently.
