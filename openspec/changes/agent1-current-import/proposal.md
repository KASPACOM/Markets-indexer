## Why

The pinned Markets baseline decodes native and Argent tokens as `KCC20`, but its
current-output importer requires a native extension for both. It also excludes
fee asks, bids, recipients and Argent V2 wrapper controllers that the decoder
registry already recognizes.

This stack targets historical revision `73903e0be7583343f34334d917e7a47bb987c9d1`
through `fix/imported-mint-summary`. It is for isolated Agent 1 baseline
integration. Review and integrate the small commits explicitly; do not retarget
this historical stack wholesale to `develop`.

## Changes

- Select native extension verification from the authenticated token profile.
- Admit the four additional exact fee templates and check both V2 wrapper bindings.
- Choose controller, root and balance/account representatives before orders or
  receipts while preserving each output's decoded state.
- Add regressions and targeted PostgreSQL 15/16 hosted qualification.

## Impact

Implementation changes are confined to
`crates/tn12-indexer-db/src/persist/current_import.rs`. Tests extend
`crates/tn12-indexer-db/tests/shadow_current_import.rs`; a dedicated workflow
checks the import path and its existing decoder, CLI, crawler and API contracts.

## Stack and remaining scope

The code branch is `feat/agent1-current-import-20261224`, based on this proposal.
The tests branch is `test/agent1-current-import-20261224`, based on code.
All PRs remain draft pending review and exact-head CI.

Unknown, KCOM and snapshot imports remain pending. The 256-output and 4 MiB
budgets, occupied-family rejection, node checks and incomplete-coverage semantics
remain in force. This stack adds no import sessions, legacy adapter, live import,
service change or deployment.
