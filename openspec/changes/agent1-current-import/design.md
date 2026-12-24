## Context

`decode_outputs` authenticates each script opening and finds its exact decoder
before it admits a template. Both supported token profiles return the name
`KCC20`. Their authenticated registry profiles distinguish native extensions and
state offsets, so the template name alone cannot select metadata handling.

An imported family can contain controller, root, holder, order and receipt
outputs. Its covenant row needs a representative; every UTXO retains its own
decoded state.

## Decisions

### Profile handling

Look up the matched KCC20 reveal's bundled profile. Native profiles continue to
require `open_current_extension`, including its commitment checks. Argent keeps
its core state and profile metadata and rejects a supplied native extension.
No native mint policy or unauthenticated name/ticker is added to Argent state.

### Fee roles and binding

Admit `KCC20OrderbookFeeAskV1`, `KCC20OrderbookFeeBidV1`,
`KCC20FeeRecipientV1` and `KCC20WrapperFeeArgentV2`. Their existing exact decoders
continue to validate state and artifact commitments. Both admitted V2 wrapper
versions must commit an `authenticatedMarketId` equal to the supplied covenant ID.

### Representatives

Prefer an admitted V2 wrapper controller, then a fee root, then a token balance
or fee account, then orders and receipts. This preference applies regardless of
manifest order. Equal-ranked outputs retain the existing first-observed choice.
Representative selection adds no dependency-closure or holdings-completeness
claim.

### Historical integration

The proposal starts from historical `73903e0`, and code and tests form a stack
above it. The shared baseline worktree remains untouched. Later integration into
another branch requires an explicit small-commit review against that branch.

## Validation and limits

New regressions cover Argent state/profile preservation, native extension
requirements, both wrapper bindings, exact fee role shapes, representative
selection and public unknown-genesis/incomplete-coverage behavior. Existing
source-floor, digest, family-conflict and rollback contracts remain relevant.

Hosted tests use disposable PostgreSQL 15 and 16 and record the tested commit.
Local verification is limited to formatting, whitespace and imported-asset policy
checks. No local Cargo build or test is authorized for this work.

KCOM, snapshot and unknown templates remain outside current import. Large
families still fail the existing bounds; no staged import mechanism is added.
No candidate capture is evidence of a current unspent output without the existing
node-verification path.
