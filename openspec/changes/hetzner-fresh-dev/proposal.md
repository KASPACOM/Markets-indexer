# Fresh TN10 DEV on Hetzner

The AWS Markets databases and snapshots were deleted. The operator approved a
fresh DEV dataset and recreating test tokens, rather than recovering old state.
The new installation must state this scope on every API response. It must not
claim a complete TN10 UTXO set or balances for tokens deployed before its anchor.

## Delivery

1. Provision PostgreSQL 16 on the new server with loopback-only access, bounded
   memory, WAL settings and rotated local credentials. Preserve the mirrored disks.
2. Add an explicit `fresh-dev` bootstrap command. It accepts only an empty TN10
   database and requires acknowledgement of incomplete pre-existing state. Obtain
   anchor identity from the synced node, validate selected-chain membership, record
   the compiled decoder identity and leave readiness false until normal admission.
3. Enable the imported GET contracts for this explicitly scoped fresh DEV dataset,
   including existing sorting, filtering and pagination. Keep recovery fencing,
   transaction evidence checks, bounds and write-route rejection. Imported seeds
   keep their existing coverage restrictions. Publish the observation boundary in
   response headers and health. Old tokens must be recreated for valid DEV tests.
4. Exercise query combinations against the scoped dataset and compare route/query
   declarations with the current legacy source. Empty responses are smoke evidence,
   not funded token-lifecycle or historical parity proof.
5. Keep all relevant covenant/KCC20 history, active state and undecoded evidence.
   Implement bounded reclamation of unrelated transport evidence only after a
   persisted replay/rollback boundary and relevance proof exist. Until then retain
   the existing 20 GiB evidence stop and add a filesystem free-space interlock.
   A stop is a safety bound, not an implemented retention policy.

## Acceptance and open work

A fresh installation must follow a source-verified checkpoint after restart, serve
its scope explicitly, and reject earlier history requests. Ordinary seeded mode
must not gain broader API coverage. No owner may turn a nonempty database into a
fresh dataset. PostgreSQL and APIs must not expose unauthenticated public ports.

Seven days is the proposed unrelated-data window, not a deletion permission for
active UTXOs, relevant history, unknown decoder inputs or dependent evidence.
Pruning, replay after pruning and reorgs across the retained boundary need their
own database regressions before enabling automatic deletion. Measure DB, indexes,
WAL and growth on this machine before claiming a steady-state disk budget.
