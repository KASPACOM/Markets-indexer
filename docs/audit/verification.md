# Audit verification

Run tests in a disposable checkout/database. The commands below need no AWS
credentials, wallet keys, production database or live TN10 node. Image and package
downloads still require network access. Local tests create and delete their own
resources; do not point test DSNs at a retained database.

## Pin the implementation

```sh
git clone --branch develop https://github.com/KASPACOM/Markets-indexer.git
cd Markets-indexer
git checkout --detach ca266c8775d3909e151f2a05c790ae57cb8672d0
git rev-parse HEAD
python3 scripts/ci/verify_import.py
```

The pinned commit predates these audit documents. Keep the handoff alongside the
checkout and record both revisions. The import verifier checks 508 imported files,
reviewed overrides, embedded assets and the decoder compatibility pin.

## Follow-up regression revision

The original implementation baseline remains unchanged. This branch adds
[test_database_safety.py](../../scripts/shadow-v2/test_database_safety.py) and a
[reviewed FK effect inventory](../../scripts/shadow-v2/fixtures/public-cascades.json).
Check out the follow-up PR's exact SHA to run these six new tests through the
commands below; checking out the original baseline runs its original 25 database
tests. Record the test revision separately from the implementation revision.

## PostgreSQL checks

Prerequisites: Docker Engine with Compose and permission to run containers.

```sh
bash scripts/verify.sh
```

The [runner](../../scripts/verify.sh) creates a uniquely named Compose project,
uses PostgreSQL 16, runs import-boundary tests plus 12 coordination, 9 snapshot
and 4 archive tests, plus 6 database-safety tests added after the implementation
baseline, and removes its own containers/network/volume on exit.
PostgreSQL uses a random loopback port. Fixtures and expected failures are part
of the tests; only a successful process exit is a pass.

## Rust and recovery regressions

Install Rust 1.95.0, pkg-config, OpenSSL development headers and PostgreSQL client
tools. Use an isolated build runner with sufficient disk/RAM.

```sh
bash scripts/verify.sh full
```

Full mode adds the eight suites in [rust-suite.sh](../../scripts/ci/rust-suite.sh).
It reserves loopback port 55439 for the existing uncertain-commit proxy test;
Docker fails if that port is occupied. Hosted verification also has explicit
V2 persistence, source, replay and API test commands in its `rust` job.
For exact coverage use the workflow steps, not the word "full" alone.

## Hosted verification and evidence

At the implementation baseline, [verification run 46884480259](https://github.com/KASPACOM/Markets-indexer/actions/runs/46884480259)
completed successfully with 13 jobs. Its push SHA is
`ca266c8775d3909e151f2a05c790ae57cb8672d0`. This is existing CI evidence,
not a new audit execution or proof of a later revision.

| Workflow | Coverage and limits |
| --- | --- |
| [verify.yml](../../.github/workflows/verify.yml) | PostgreSQL 15/16 coordination/snapshot/archive; targeted Rust and eight regression suites; Compose cleanup; runtime image and TLS checks |
| [physical-seed.yml](../../.github/workflows/physical-seed.yml) | Separate PostgreSQL 15/16 clone adoption, provenance, attestor, checkpoint supplement and private-bootstrap tests; not implied by the 13-job run |
| [seed-tools.yml](../../.github/workflows/seed-tools.yml) | Separate seed image build/help/export; not a deployed clone or live security proof |

Each relevant workflow records a tested SHA. Download available logs/artifacts and
check that SHA against the review target. Retention is limited, especially for
physical-seed and image artifacts; expired evidence must be reproduced. A green
workflow at another commit does not establish verification of the audit target.

Physical qualification has path-filtered PR triggers and manual dispatch. Follow
its explicit setup and test steps for a local reproduction or run it on the frozen
audit ref in an authorized CI environment. Do not execute live bootstrap/adoption
commands from the operations guide as a substitute for these fixture tests.

## Coverage exclusions

See [testing.md](../testing.md) for ignored tests and required fixture variables.
Capture-only benchmarks, live RPC smoke tests and retired protocol cases are not
all executed by default. Offline fixtures do not establish complete historical
coverage, real-seed parity, full API parity, sustained load or deployment readiness.
The three-read HTTP comparator is sampled evidence only; changing source responses
are inconclusive and equal errors do not pass parity.

## Evidence to return

For each suite retain the exact checkout SHA, commands, dependency/tool versions,
exit codes, logs, test counts and skips. Record any fixture changes. For database
findings include the final schema/query plan or transaction sequence needed to
reproduce the result, with private data removed. List unexecuted suites explicitly.
