# Physical DEV seed and 24-hour validation

Approved choices: full copy first, no source writer pause, 24 hours of observation
once V2 has caught up. No consumer cutover or automatic historical pruning.

Capture the healthy encrypted standby volume without stopping replication. Restore
it to an isolated 2 TiB DEV volume and PostgreSQL 15 instance on a dedicated node.
Remove replication configuration on the copy before startup, disable inherited
login credentials, and give the copy a new database name and instance UUID.

A physical copy is not an activated V2 seed. Add an explicit clone-adoption tool
which requires the bootstrap identity, source provenance, migration checksums,
complete table inventory and exact committed TN10 checkpoint. Reject unresolved
recovery, ambiguous checkpoint evidence and state beyond the cursor. Never choose
MAX(blue_score) or the current node tip as a replacement checkpoint.

Compute reproducible multiset proofs over all retained rows, including every active
UTXO regardless of age. Stream row digests with bounded memory and disk-backed
sorting on the copy only. Install V2 identity and writer guards transactionally;
readiness and source validation remain false until normal live node admission.
Keep the existing empty-database initialization and logical seed format unchanged.

Use a distinct manifest format for physical adoption. It records the source image,
decoder compatibility, source and clone volume IDs, snapshot ID, PostgreSQL identity,
recovered position, schema checksums, checkpoint and table proofs. Refuse an already
adopted database, wrong instance, source database name, changed state or incomplete
recovery. Failed qualification never changes the source. Limit snapshot attempts
to three; retain diagnostics and stop if no copy qualifies.

Validate PostgreSQL 15/16, corruption and crash rollback, all-row and active-UTXO
proofs, repeated adoption and writer fencing. Keep proposal, implementation and
verification in separate PRs; review GitOps separately. After activation, compare
supported nonempty API examples and observe lag, RSS, WAL, disk growth and readiness
for 24 hours. Test V2 restart and reconnect without affecting V1. Stable mismatches
must be explained; changing source reads and errors are not parity passes.

The five-second lag and two-minute restart figures remain provisional. Natural
traffic does not certify saturated throughput. After evidence collection, scale
down the temporary V2 workloads and retain owned recovery artifacts seven days.
