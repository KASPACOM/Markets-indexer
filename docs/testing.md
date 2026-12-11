# Verification coverage

`bash scripts/verify.sh` runs PostgreSQL 16 coordination, snapshot and archive
tests in an isolated Compose project. `bash scripts/verify.sh full` also runs
the imported Rust suites. The full mode requires the host Rust toolchain and
PostgreSQL client. Both modes clean up their own Compose resources on exit.

Hosted verification has these jobs:

- PostgreSQL 15 and 16: 12 coordination, 9 snapshot, 4 archive and 6 database-safety tests.
- Targeted Rust: actual persistence/reorg, bounded intake, source admission and
  identity, restart/replay, supported HTTP parity and rejected coverage,
  API concurrency admission and deadline release.
- Regression matrix: general workspace, DB unit/doc/examples, two DB integration
  shards, crawler, release writer recovery, release crawl budget and large-family lookup.
- General suite also runs the recovery-audit Python tests and ignored projector
  interruption regressions against its disposable migrated database.
- Local Compose command on a clean hosted clone.
- Release image build plus both packaged binary help commands. No image is pushed.

Every job uploads its tested SHA. Job logs contain test counts and failures.
Imported `#[ignore]` annotations stay unchanged. Release budget, active-output
ordering and projector tests have explicit jobs that opt into their named ignores.
Existing capture-only tests remain ignored: `captured_full_window_paired_benchmark`
requires TN10_CONSOLIDATION_FIXTURE, and
`captured_window_matches_reference_and_reuses_verified_baseline` requires
TN10_GENESIS_CAPTURE. Live wRPC/REST smoke tests require TN10_WRPC_TEST_URL or
TN10_REST_TEST_URL and remain out of this offline suite. Tests for retired
protocol profiles retain their upstream ignore annotations. These are not
claimed as executed coverage.

Full local verification reserves 127.0.0.1:55439 because the existing uncertain-
commit fault proxy asserts that port. If occupied, Docker refuses the bind;
the runner never attaches to another database. PostgreSQL-only mode uses a
random loopback port.

The provenance check retains byte identity for imported code, migration checksums
and fixtures. Changes to imported files require a reviewed entry in
`extraction-changes.json`; `upstream-files.json` stays the historical source hash.
The decoder compatibility pin must be reviewed separately when decoder behavior changes.

Offline tests use synthetic state, mock nodes and retained historical fixtures.
Real seed inventory, live parity/load, full API coverage, compact retention,
DEV deployment and consumer cutover are separate gates.

The runtime image must connect to PostgreSQL with `sslmode=verify-full` and a
private CA. `python3 scripts/ci/test_image_postgres_tls.py IMAGE` runs both shipped
binaries against an isolated TLS PostgreSQL fixture. It requires authenticated
SQL to reach the deliberately invalid shadow-identity check, then checks that an
untrusted CA and a wrong DNS name fail during TLS verification. The fixture uses
an internal Docker network, publishes no ports and removes its own container and
network. Both image workflows run it before accepting or exporting an image.

SQLx enables `tls-rustls-ring` explicitly; runtime-tokio alone provides no TLS
backend. The decoder compatibility pin and migration bytes remain unchanged.

The database-safety suite applies all public migrations in a new disposable database
per test. It checks the reviewed foreign-key effect inventory, guard installation,
unfenced deletion, cascade preimages/rollback, and total evidence-budget failure
before and during a plan. The recovery case resumes the committed cursor under a
new epoch after an explicit capacity increase; it does not prune evidence.
The fixture `scripts/shadow-v2/fixtures/public-cascades.json` records all public
foreign keys with cascading, null-setting or default-setting effects at the audit
baseline. A changed inventory requires review, not automatic regeneration.
These synthetic checks are not a proof of compact-retention dependency closure.

## Combined split-worker reorg regressions

The [coverage plan](plans/split-reorg-recovery.md) maps the legacy scenarios to
V2. `shadow_direct_sync` adds three persistence cases:

- `split_interrupted_reorg_reaccepts_without_duplicate_history` interrupts after
  every committed removal, including the final removal before completion.
- `split_interrupted_reorg_replaces_competing_spend` uses a synthetic competing
  transaction with the same inputs and a distinct ID.
- `split_interrupted_token_reorg_preserves_holder_balances` replays the first four
  captured token/main transactions and requires a nonempty holder oracle.

Each compares UTXOs, actions (excluding only generated action IDs) and holders
against uninterrupted legacy persistence, checks stale-owner rejection and
idempotent cursor retry, then processes historical duplicates. These simulate
client/owner loss at transaction boundaries; they do not kill a live process or
validate synthetic transaction signatures.

`serving::recovery_tests::split_reorg_revokes_receipts_and_fences_balances_until_publication`
uses real format-2 admission, removal and completion with an explicitly
synchronized HTTP read. Its bank handlers are fixed snapshots, and successful
node verification is a fixture. It tests API admission, not token projection.

`WorkerSplit.test_reorg_during_projection_rejects_stale_publication` runs the real projector and pauses it just
before publication. Another connection completes a newer reorg. The old builder
must return a retry without publishing its target even after invalidation clears, leave the published
selector fenced, and publish the corrected UTXO amount only on its next build.
Canonical row changes in this test are fenced fixture writes; the Rust cases
exercise the actual domain rollback. This test runs in the hosted Rust job with
`SHADOW_SPLIT_TEST_BINARY`; the PostgreSQL-only jobs explicitly skip it.
