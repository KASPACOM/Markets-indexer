# Recover token evidence independently of trading import

A token can have surviving on-chain outputs even when its deployment transaction
has left the available source history. The backend also retains setup transaction
bytes, token receipts and wrapper/fee-market identifiers. These are useful
recovery candidates, but they do not establish complete balances by themselves.

The first deliverable collects this evidence and rehearses decoding it in a
separate disposable database. It does not import data into the running V2
instance or change platform trading registration.

## Scope

1. Collect one requested TN10 token's saved backend records, recompute stored
   signed transaction IDs, retrieve retained accepted transactions, and query
   current outputs at the discovered addresses.
2. Record source gaps, observation boundaries, script hashes and SDK hashes.
   Keep current-state, historical and atomic-snapshot completeness false.
3. Prepare dependency-ordered fixtures only from transactions with retained REST
   acceptance records. Never invent block acceptance for backend-only bytes.
4. Replay with a pinned existing API image in a private Docker network and a
   temporary PostgreSQL database. Publish no ports and provide no live credentials.
5. Report decoded contracts, holder rows, market API responses and output
   comparisons. Remove every temporary container and network, including after
   an error. An output match does not establish an exhaustive holder inventory.

## Follow-up gates before a live recovery import

- Establish acceptance and current state for the market root and protocol account
  whose signed bytes survive but whose REST acceptance records are unavailable.
- Decode and validate the fee-ticket root and its dependencies.
- Reconcile spends, additional holders and mint-authority state at a consistent
  node/checkpoint boundary. Address discovery alone is not an exhaustive scan.
- Implement the V2 import through its canonical evidence and recovery fences,
  with undo, exact cursors, projection verification and repeatable recovery tests.
- Preserve explicit coverage status until these checks pass. Trading registration
  remains independent of token visibility in wallets.

## Acceptance criteria

The rehearsal reports missing evidence without synthesizing it, cannot receive a
live database URL, and leaves the running writer/API unchanged. Negative tests
cover tampering, malformed identities, ancestry cycles, source gaps, cleanup
failure and output mismatches. No live evidence or credentials enter Git.
