# Explicit offline current seed

`tn10-shadow-indexer import-offline-seed` previews a single complete selected
manifest for an empty isolated fresh DEV dataset. Apply requires both `--apply`
and the digest of the exact file bytes. Normal `import-current` retains its
256-output and 4 MiB limits.

The strict `tn10-offline-current-seed/1` document contains `network`, `instanceId`,
`floorHash` and `outputs`. It admits at most 4,096 outputs and 128 MiB of exact file
bytes. The floor must be the dataset's unchanged fresh DEV checkpoint. There can
be no covenant, UTXO, action, deferred decode, acceptance event or non-floor block
already represented. No family can be added later through this offline path.

Preview contacts a synced TN10 node and verifies every supplied outpoint's exact
address, amount, script, covenant binding and DAA score, plus floor membership.
It performs no migration or database write. The explicit offline verifier allows
4,096 addresses; ordinary current verification retains 256. Returned UTXOs remain
bounded at 4,096, RPC frames at 8 MiB and aggregate response bytes at 64 MiB.

Only apply installs the optional `003_offline_current_seed.sql` migration, inside
the ownership transaction. The new plan/step flags are immutable and can admit
only one current step with the exact offline format into the empty unchanged-floor
scope. Ordinary plans retain 64 MiB evidence limits and ordinary steps retain
8 MiB limits. Offline evidence has a separate bound of 256 MiB plus 64 KiB for
JSON escaping and metadata, and the whole plan has a further 64 KiB allowance.
The exact manifest text is stored once with its digest, floor and checkpoint;
there is no second copy of the output array. Public-row undo limits are unchanged.

All outputs commit in one existing fenced current step. A failure rolls back
outputs, preimages, revision and cursor together. A restart reparses the exact
stored manifest, checks its digest and identity, and repeats live source checks.
That verification also runs before releasing a plan resumed after seal. Ordinary
archive replay cannot apply current steps.

The immutable step is provenance for supplied outputs, not a proof of complete
holdings, history or dependency closure. Existing false completeness flags and
public unknown-genesis behavior remain in force. Unknown or invalid artifacts
fail admission. Missing or unsupported candidates remain in the independent
preservation inventory.

This command creates no scheduler, chunked family continuation, fabricated
acceptance or deployment history. Runtime source and service changes require
separate authorization. A common verified import anchor and current output
qualification are operational gates outside this implementation.
