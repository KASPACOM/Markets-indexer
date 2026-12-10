# Direct transaction sync parity with the legacy indexer

The legacy `kaspa-covenants` API fetches a requested accepted transaction and
persists it immediately. Markets V2 currently queues only a wake-up hint for its
historical scanner. That is insufficient when the scanner is behind.

Reference: [legacy tx_sync_now at 73797ff](https://github.com/KASPACOM/kaspa-covenants/blob/73797ff85aee6b83b8912fe1064c34959a8a7f79/crates/tn12-indexer-api/src/main.rs#L2548).
The backend already forwards submitted TXIDs to `/tx/{txid}/sync`.

## Required behavior

An authenticated request can index its accepted transaction before historical
catch-up. Reuse the legacy decoder and persister. Keep the historical checkpoint
unchanged until continuous scanning reaches that block. Return pending while
acceptance, input state, decoding or publication is incomplete.

REST locates a transaction's accepting block. The configured node supplies the
accepted transaction body and proves its accepting block. Parent bodies may
supply authenticated input identity without importing historical sibling outputs
as unspent. Missing covenant state remains pending; direct sync is not an older
token bootstrap or proof of complete wallet coverage.

Apply work through the existing writer ownership, journal, undo and publication
boundary. A request never obtains a second unrestricted protocol-state writer.
Bound request admission, source bytes, parent lookups and outstanding ahead
transactions. An unavailable transaction must yield to other requests and normal
history processing.

Track ahead acceptance separately from expiring requests. Reconcile forks above
the historical checkpoint, including dependent transactions. Historical replay
must recognize exact, successfully decoded direct transactions and preserve
subsequent spends without counting effects twice. Keep recovery and market
checks enabled.

## Acceptance tests

- Direct deploy and spend become visible while the historical checkpoint stays
  behind; normal historical replay leaves the same state and no duplicate effects.
- An orphan above an unchanged checkpoint and its dependent transactions revert.
- A crash before publication resumes safely; an obsolete owner cannot commit.
- Missing parents, unaccepted transactions and source timeouts stay pending and
  do not stop unrelated work.
- Stale proof cannot return successful sync. A TX receipt does not imply complete
  history or fresh serving-bank projections.

## Release boundary

The current DEV deployment uses format 1. The opt-in format-2 worker split has a
separate serving bank and freshness contract. It must not bypass that contract
or refresh a historical checkpoint timestamp to claim that direct sync succeeded.
Any implementation limitations must be recorded and tested before review.
No deployment, migration, pruning or transaction broadcast is part of this PR.
