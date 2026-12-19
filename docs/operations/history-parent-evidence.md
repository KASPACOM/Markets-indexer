# Fetch missing history parent evidence

The history worker has canonical child acceptance receipts but cannot prepare
repairs whose parents were never retained locally. Faster claim scheduling does
not supply these bodies. Collect missing parents outside the canonical writer.

## Evidence boundary

Enable collection only with an explicit `SHADOW_HISTORY_REST_URL` after migration
018. Each of the two preparation jobs fetches at most two parent responses per
pass. The existing bounded REST reader limits transport. Store bodies only after
recomputing their consensus transaction ID. The zero reconstruction candidate
must match exactly. History accepts ordinary version-0 and version-1 bodies;
version-0 covenant bindings are rejected because that ID does not commit to them.
Unsupported versions or unavailable fields remain unverified. The direct-sync
version-1-only commitment helper is unchanged.
Discard REST acceptance, address, timestamp and witness claims from cached bodies.

Store candidates separately from canonical tables. A lease-fenced per-job input
cursor preserves scan progress across missing parents and restarts. Stored bodies
survive retries. Cap each normalized body at 1 MiB and the cache at 4096 bodies or
256 MiB. No response creates a transaction, UTXO, balance or acceptance receipt.

The writer independently recomputes commitments before hydrating an ordinary
unbound P2PK funding input. The retained child's canonical acceptance and referenced
outpoint authenticate that funding content. Existing amount/script conflict checks,
reorg checks, affected-state checks, publication and canonical ownership still apply.

Covenant and other P2SH parents are collected but do not become funding or live
UTXOs. They require a separate ancestry reconstruction proof before application.
The current change must not claim those jobs complete. Missing bodies remain
unverified; their dependent family waits while unrelated jobs continue.

## Rollout and validation

1. Review schema, collection and consumption changes plus regression tests.
2. Require revision-specific CI, including existing direct-sync archive regressions.
3. Install additive migration 018 before enabling the preparation environment flag.
4. Deploy the reviewed writer and repair images with one canonical writer.
5. Retry eligible missing-evidence jobs through the normal history retry function.
6. Measure completed receipts, remaining unresolved jobs and live batch/serving
   behavior separately. A fetched body or history HTTP 200 is not recovery completion.

Rollback disables `SHADOW_HISTORY_REST_URL` and preserves cached bodies and cursors.
Old workers ignore the additive table. No canonical cursor jump or journal deletion
is required. Decoder identity and public endpoints stay unchanged.
