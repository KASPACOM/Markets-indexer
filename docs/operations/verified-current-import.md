# Verified current-output import for TN10 DEV

Status: implementation and live validation pending.

KCOMV3's old transaction ancestry is partly unavailable. Backend records still
contain script openings, and TN10 exposes current UTXOs with native covenant IDs.
The import uses those two sources to recover supplied current outputs. It does
not establish that every holder or historical transaction has been found.

## Admission and evidence

The operator supplies a bounded manifest of outpoints, native covenant IDs,
amounts, script public keys, addresses, DAA scores and complete redeem scripts.
Native KCC20 outputs also need the committed extension opening. The command
previews by default; applying requires the exact file digest and an explicit flag.
Private backend records and wallet evidence stay outside the repository.

The runtime verifies each script against the pinned decoder, its P2SH hash and
address, then compares every field with a synced TN10 node's current UTXO view.
Mint extensions must match the full commitment. Holder extensions authenticate
immutable token metadata only, so another mint lane cannot supply a holder's
remaining supply or mint status.

This path is limited to the existing incomplete fresh DEV dataset. Outputs must
predate its verified seed floor. Existing or pending families are rejected to
avoid overwriting state or hiding unresolved activity. Unknown programs are
rejected. Global and historical coverage remain incomplete.

## Commit and recovery

A single `current` plan step records the complete evidence under the existing
ownership fence. Its base and target are the current committed checkpoint.
State, undo records and cursor commit together. Projections run before the usual
consumer verification, seal and release. Ordinary offline replay rejects current
imports; live resume validates the stored evidence against the node again.

The legacy schema requires creation and genesis references. Imported rows use the
verified seed floor internally and carry `claim_source=verified-current-utxo` plus
`currentStateBootstrap` provenance. Public summaries return unknown genesis and
creation time for these rows. No historical transaction, acceptance event or
trade is synthesized. The original signed evidence remains in the immutable plan.

An unsealed import whose output has since been spent fails closed on resume.
Operators must investigate the retained plan; they must not skip the cursor or
publish stale balances. An already sealed plan can complete its release normally.

## Validation and rollout

1. Test script and extension tampering, malformed bounds, native identity and
   amount mismatches, and unsupported templates.
2. Test the actual SQL fence, atomic rollback, idempotent cursor, existing/pending
   family rejection, unknown genesis responses and ordinary post-import spends.
3. Run the exact revision in hosted CI and build its image.
4. Rehearse the private manifest in an isolated V2 database with live node proof.
5. Back up DEV, deploy the verified runtime, preview again, then apply while the
   writer is paused. Resume the writer and check checkpoint progress.
6. Verify KCOMV3 balances, wrapper and fee-ticket root through indexer and backend
   APIs. A signed deploy/trade is a separate end-to-end result.

Production bootstrap, complete holder discovery, automatic missing-ancestry
retrieval and general evidence pruning remain separate work.

## Snapshot and KCOM actor admission

Exact recognized snapshot controller/bootstrap openings retain their nested decoded state as the UTXO state and keep the full constructor metadata separately. KCOM outputs retain each actor's flat state and mode name. A shared lineage chooses its vault as the representative, while every shard and settlement keeps its own state. This does not certify dependency closure, spendability or complete balances; bootstrap provenance records those limits. No historical actions are inserted.
