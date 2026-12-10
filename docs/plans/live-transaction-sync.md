# Live transaction sync

`POST /tx/{txid}/sync` currently reports canonical ingestion progress but does not request work. The backend calls it after broadcasts and during lifecycle recovery.

Implement a bounded, durable request queue in `shadow_v2`, separate from canonical state. Retain the endpoint's authentication and rate limit. Deduplicate transaction IDs, cap pending requests, expire abandoned requests, and notify the existing writer after the queue commit. The writer remains the sole canonical mutator and processes chain dependencies in order using its existing fenced plans. While requests are outstanding, successful cycles use a short polling interval; errors retain normal exponential backoff.

The API waits briefly for an accepted, decoded transaction in a published generation. Each observation takes and releases the read fence; no lock is held while waiting for the writer. Return 200 only for verified results. Return 202 with queued/pending status when the deadline expires. Pending requests can be accepted during recovery, but cannot expose intermediate state. Unknown transactions expire and cannot block ingestion. Force redecoding remains an explicit operator action.

This path accelerates canonical ingestion when near the tip. It cannot safely jump over a large historical backlog or manufacture missing parent evidence. Those cases return pending rather than an incorrect balance or false indexed receipt.

Upgrade the queue schema explicitly before enabling the new API/writer binaries on an existing database. Ordinary service startup must not change the schema. No live upgrade or deployment is included in this implementation task.

Validation: queue deduplication/capacity/expiry, notification after commit, recovery admission without premature success, no shared fence held during the wait, decoded/deferred/removed distinctions, restart durability, and unchanged canonical revision when only admitting a request.

## Existing DEV database upgrade

Before deploying the new binaries, run `scripts/shadow-v2/upgrade_tx_sync.py --instance-id EXPECTED_UUID` with `SHADOW_DATABASE_URL` supplied privately. The script checks the exact TN10 instance identity and installs only the operational queue and its request function inside one transaction. It does not publish state, alter a checkpoint, or enable legacy direct writes. Running the new API without this upgrade returns unavailable for sync; ordinary canonical ingestion continues if queue maintenance is unavailable.

Queue bounds: 1,024 distinct transaction IDs, two-minute expiry, duplicate requests do not extend expiry. The API waits up to two seconds between short publication observations and returns 202 if still pending. A writer notification is delivered only after admission commits; a restarted writer also checks the durable queue. Pending hints shorten successful-cycle sleep to 100 ms. Error backoff and chain confirmations remain unchanged. After expiry, the caller may submit another request; this never removes canonical transaction data.
