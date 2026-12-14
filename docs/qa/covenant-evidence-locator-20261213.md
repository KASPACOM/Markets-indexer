# Retained native covenant evidence locator

The backend needs candidate transaction IDs before it can authenticate an external
KCC20 implementation. Template recognition must not be required to locate a native
covenant observation.

`GET /covenants/{id}/evidence?after={opaqueCursor}` is a read-only diagnostic route.
It returns the configured network, exact covenant identity, up to four transaction
candidates and an optional continuation. Every response reports
`requiresSourceVerification: true`, `scope: retained_evidence` and
`historyComplete: false`.

The first phase uses the existing covenant/blue-score ordering index, reading at
most five current-output rows. The second reads at most 129 deferred sequence rows
before testing status and native covenant membership. Empty pages can carry a
continuation. Callers must preserve that continuation rather than treating an empty
page as exhaustion. No global family sort or unbounded GIN result materialization
is required.

`activeEvidenceComplete` reflects the active-output ordering backfill's `ready`
state in the same read snapshot. It does not certify complete holdings or token
compatibility. Missing candidates are not proof that a covenant does not exist.

Existing admission, coordination and recovery fencing remain active. The route is
allowed as incomplete evidence, including pending identity observations, because
it never exposes balances or authorizes spending. Source acceptance, native
outpoint binding, contract recognition and canonical persistence remain separate.

## Verification

- Cursor and covenant syntax rejection.
- Pagination across unrelated deferred prefixes and resolved rows.
- Unknown-template current output observations.
- Recovery fence blocks the route when the canonical state is not ready.
- PostgreSQL EXPLAIN uses an index scan without Sort on 10,000 retained rows.
- All results remain explicitly incomplete and require source verification.

Local Rust compilation, two PostgreSQL integration cases and the cursor unit test
passed. Hosted CI and rollout remain separate gates.

The requested external token
`7efa96af757d56d75e371daa53520b431e96ca53e7a4c4ce93ea758d47071072`
has not been recovered or proven compatible. This locator does not complete its
funded import/market lifecycle on its own.
