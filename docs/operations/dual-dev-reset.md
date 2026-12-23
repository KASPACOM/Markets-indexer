# Two-installation TN10 DEV reset

Agent 1 owns preservation, baseline qualification, infrastructure and routing.
Performance changes and payload changes belong to separate work and must not be
required to bootstrap these installations.

## Fixed inputs

| Installation | Candidate revision | PostgreSQL | API | Metrics |
| --- | --- | --- | --- | --- |
| Legacy, kaspa-covenants | `73797ff85aee6b83b8912fe1064c34959a8a7f79` | 55433 | 18081 | 19091 |
| Markets-indexer | `73903e0be7583343f34334d917e7a47bb987c9d1` | 55434 | 18082 | 19092 |

Run on the existing Hetzner host using separate networks, volumes, credentials,
queues and instance identities. Bind host ports to loopback. Reserve the metrics
ports until the pinned binaries' metrics interfaces have been qualified. Never
connect an older binary to an existing database. Keep KRC721 services untouched.

The revisions are candidates. Record runtime image digests, source and decoder
revisions, migration checksums, CI runs and required compatibility patches in the
private version lock. A successful image build does not certify its database or
API behavior. Baseline measurements must identify every compatibility patch.

## Preservation contract

Preserve all discovered, verifiable assets, including KCOM/FeeTicket foundations,
protocol accounts, holders, mint authorities, wrappers, reserves, orders,
snapshot controllers, Argent wrappers and KCOM vault state. Relevant transactions
must not depend on trading registration or TX-sync submission.

Capture canonical and both serving databases independently, along with backend
lifecycle records and immutable artifacts. Candidate observations are not a seed:
they do not establish current spendability, a shared checkpoint, complete holder
enumeration or history. Keep conflicting observations rather than choosing a
database as authoritative. Keep unresolved assets explicit and incomplete.

The preservation inventory records exact outpoints, integer amounts, native
identities, scripts, metadata openings, provenance and dependency evidence. It
must distinguish candidate state, live-verified state and archive-only records.
Never assign archive-only status merely because verification failed. Capture
unknown-family inventory too; retain its full recovery evidence in the original
backup rather than declaring it irrelevant.

Backend backups include active and archived lifecycle collections, operation
receipts, migration state/artifacts, campaign state, wrapper overrides and fee
configuration. Restoring those records must not reactivate old jobs.

## Gates and sequence

1. Recheck service owners and acquire the deployment lock. The existing serving
   handoff must finish or yield ownership before its services are paused.
2. Keep source-node recovery with its current owner. Require a synced TN10 source
   with covenant-aware UTXO and accepted-chain APIs before seed verification.
3. Qualify candidates privately with empty, version-correct databases. Patch only
   required compatibility. The Markets current-import allowlist and family/byte
   bounds are not sufficient for the full inventory. Legacy needs its own
   adapter; never transplant V2 coordination tables.
4. Pause platform submissions and transaction producers. Reconcile accepted and
   uncertain operations; never automatically rebroadcast an uncertain operation.
   Drain writer, repair and publication work, then freeze retention.
5. Capture a recoverable full PostgreSQL cluster backup and backend backup.
   Retain configuration and images. Store a checksummed encrypted copy in the
   private TN10 archive bucket under a unique reset prefix. Restore it in isolation
   and compare recovery state and active outputs. A checksum alone is not a
   restore rehearsal. Require free space for the restore plus 200 GiB headroom.
6. Start durable accepted-chain capture before live output enumeration. Reconcile
   all additions/removals to one anchor and retain the continuation. Reject gaps,
   invalidated anchors and unverifiable required dependencies. Node observations
   taken at different times are not an atomic snapshot.
7. Import equivalent state through version-specific adapters. Bounded chunks must
   remain unpublished until the whole seed is verified. Record explicit bootstrap
   provenance, unknown genesis and incomplete history. Reorgs below the verified
   boundary fail closed and require revalidation.
8. Qualify both installations privately, then route the existing public endpoint
   to Markets. Legacy remains the private comparison endpoint. Resume only
   reconciled workers with their existing API/migration-worker ownership split.

Do not delete original databases, volumes or backups. Their deletion requires a
separate explicit decision. Do not change source-node storage in this task.

## Qualification and rollback

Compare balances, orders, fees, sorting and pagination at identical verified
checkpoints. Test restart during import/application, reconnect, duplicate
delivery, reorgs and incomplete-state responses. Prove an imported output can be
spent. Run deploy, mint, transfer, wrap/unwrap, order placement, partial fill,
cancellation and FeeTicket waiver with independent input/output accounting.

Use the recovered QA controller after checking its signing lease. Resolve pending
signatures first. Record unsupported flows as gaps rather than treating a catalog
entry or unsigned build as a passed journey.

Measure from independently observed node acceptance to correct visibility through
public balance/order queries. Retain transaction IDs, expected values, observation
times, checkpoint, sample count, p95, p99, errors and unresolved observations.
Record stage timings, queue growth, database size and WAL. Two seconds is the p95
objective, not a deadline that cancels processing. Hand unchanged fixtures and
baseline measurements to Agent 2 before performance work is deployed.

Rollback first pauses producers. Reconcile post-cutover transactions into the
original installation and verify it before restoring routing. If reconciliation
cannot finish, retain maintenance mode. Do not point users to stale balances.

Report code, CI, backup, restore, seed verification, deployment, correctness and
performance separately. A blocked source or ownership gate must remain visible.
