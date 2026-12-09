# External audit handoff

Prepared on 2026-12-06. Status: ready for independent code review; no external
audit verdict is recorded in this package. DEV operation is paused. The audit
can run with disposable databases, mock nodes and committed fixtures.

## Internal follow-up

[Internal audit, 2026-12-09](internal-20261209.md) records the review of merged
revision `98cf685`, confirmed restore/export findings, dependency triage and
regression evidence. Keep that later review separate from this original handoff baseline.

## Review identity

| Item | Baseline |
| --- | --- |
| Repository | [KASPACOM/Markets-indexer](https://github.com/KASPACOM/Markets-indexer) |
| Implementation branch | `develop`; `main` is currently a bootstrap only |
| Implementation commit | [`ca266c8775d3909e151f2a05c790ae57cb8672d0`](https://github.com/KASPACOM/Markets-indexer/commit/ca266c8775d3909e151f2a05c790ae57cb8672d0) |
| Imported source | `2306f23cd3bacff4ead8d78477563697579a6057` |
| Decoder compatibility | [decoder-compatibility.txt](../../decoder-compatibility.txt); distinct from the runtime commit |
| Network | Kaspa testnet-10, one dedicated database per instance |
| License | [MIT](../../LICENSE) |

These audit documents are a later documentation-only addition to the implementation
baseline. Record both the handoff checkout SHA and implementation SHA in the report.
Any subsequent code fix needs its own revision and regression evidence.
The [provenance manifest](../../upstream-files.json),
[reviewed extraction overrides](../../extraction-changes.json) and
[upstream explanation](../../UPSTREAM.md) are included locally. Access to the
original private repository is not required to build or test this repository.

## Reading order

1. [Architecture and runtime boundaries](../architecture/tn10-shadow-v2.md).
2. [Database structure and audit invariants](database.md).
3. [Reproduction commands and evidence boundaries](verification.md).
4. [Known gaps and unproven operational claims](known-gaps.md).
5. [Physical seed operations](../physical-seed-operations.md), when reviewing clone adoption.

Historical design documents in [docs/plans](../plans) explain decisions. Their
infrastructure observations are dated evidence, not current deployment status.
The implementation and tests at the pinned revision take precedence over earlier
SQL proposals or pseudocode from discussions.

## Scope and source map

| Area | Source | Review focus |
| --- | --- | --- |
| Runtime coordinator | [shadow_main.rs](../../crates/tn12-indexer-cli/src/shadow_main.rs) | Ownership, durable plans, restart, source admission and error handling |
| Node adapter | [shadow_source.rs](../../crates/tn12-indexer-crawl/src/shadow_source.rs) | Node-supplied acceptance order, continuity, removals and byte/work bounds |
| Database coordination | [001_coordination.sql](../../crates/tn12-indexer-db/shadow-migrations/001_coordination.sql) | Epoch fencing, exact progress, consumer completion, sealing and release |
| Database lifecycle | [shadow.rs](../../crates/tn12-indexer-db/src/shadow.rs) | Instance/decoder identity, migration checksums, trigger inventory and writer pools |
| State effects | [persist/shadow.rs](../../crates/tn12-indexer-db/src/persist/shadow.rs) and [persister](../../crates/tn12-indexer-db/src/persist) | Atomic effects/undo/cursor, rollback and inherited projection behavior |
| Existing data model | [149 SQL migrations](../../crates/tn12-indexer-db/migrations) | Final schema, indexes, constraints, cascades and upgrade behavior |
| API reads | [shadow.rs](../../crates/tn12-indexer-api/src/shadow.rs) | Read locks across handler queries, admission limits, deadlines and history restrictions |
| Protocol interpretation | [decoder](../../crates/tn12-indexer-decoder) and [core](../../crates/tn12-indexer-core) | Evidence parsing, canonical identity and derived covenant/KCC20 state |
| Snapshot and archive | [snapshot.py](../../scripts/shadow-v2/snapshot.py), [archive.py](../../scripts/shadow-v2/archive.py), [replay tests](../../crates/tn12-indexer-cli/tests/shadow_replay.rs) | Consistent exports, complete evidence bytes, identity checks and offline replay |
| Physical clone adoption | [adopt_clone.py](../../scripts/shadow-v2/adopt_clone.py), [clone_provenance.py](../../scripts/shadow-v2/clone_provenance.py), [attest_clone.py](../../scripts/dev/attest_clone.py), [bootstrap_clone.sh](../../scripts/dev/bootstrap_clone.sh) | Signed provenance, private bootstrap, retained-row proofs and fail-closed adoption |
| Build and supply chain | [Cargo.lock](../../Cargo.lock), [runtime image](../../Dockerfile.shadow-v2), [workflows](../../.github/workflows) | Dependency pins, source/decoder labels, TLS and packaged binaries |

The audit includes inherited code reachable from V2, even where crate names still
say `tn12`. Legacy commands remain for compatibility and regression tests; their
presence does not make them supported V2 entry points. External consensus
correctness, wallet signing, contract bytecode security, frontend behavior and
live AWS/Kubernetes security are separate assessments. Decoder interpretation and
handling of untrusted node/archive input are in scope.

## Trust boundaries

- The node provides acceptance and ordering evidence. Review how V2 checks network,
  checkpoint and continuity rather than assuming any reachable RPC is valid.
- Operators select the source, seed and instance identity. Signatures and hashes
  establish particular provenance claims; they do not prove complete chain history.
- Database write fences coordinate trusted application writers. PostgreSQL
  superusers and owners able to change triggers/schema remain privileged. Review
  grants and deployment roles separately from stale-writer protection.
- HTTP clients may issue concurrent or expensive reads. Check consistency,
  coverage errors, bounded admission and release of locks after cancellation.
- Archive data and restored state must be verified before use, including actual
  evidence bytes and the decoder needed to interpret them.

## Evidence labels

Use `documented`, `source-reviewed`, `reproduced`, or `live-validated` for each
claim. A review of these documents alone cannot mark runtime correctness or
supply-chain security as passed. Existing CI is evidence for its recorded revision
and executed cases only. Keep known design limits separate from demonstrated bugs.

The implementation names are `control.active_plan`, `control.completed_plan` and
`control.ready`. Earlier discussion names such as `completed_plan_id` and
`recovery_mode` are not columns in this V2 schema.

## Requested report

For each finding record severity, affected commit and file/function, prerequisites,
reproduction, expected/observed behavior, impact and suggested regression test.
Distinguish confirmed defects from design limitations and missing measurements.
Send security-sensitive findings through the private channel agreed with the
repository owner; do not attach credentials or raw database exports to public issues.

The final report should name reviewed and excluded paths, test commands/results,
unresolved findings, remediation commits and retest results. A passing test suite
alone is not approval for consumer cutover or a claim of complete historical data.
