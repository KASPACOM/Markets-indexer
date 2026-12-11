# Direct sync with pruned plain-KAS funding parents

Issue: https://github.com/KASPACOM/Markets-indexer/issues/83.

A newly accepted deployment can spend an old plain-KAS UTXO whose parent is absent from REST. The current direct source aborts before admission while looking up that parent. The historical scanner keeps running, but the new deployment cannot proceed through backend verification.

Provide an optional operator-controlled archive manifest for immutable funding prevouts. The feature is disabled unless `SHADOW_DIRECT_PARENT_ARCHIVE` names a file. It applies to both canonical formats and changes no database schema or serving policy.

Manifest: `schema: markets-prevout-archive/v1`, exact network, and at most 32 V1 transaction bodies; maximum file size 4 MiB before parsing. On an explicit missing-parent response only, reconstruct the complete parent consensus transaction and require its TXID to equal the child input's outpoint hash. Zero sequence, lock time and gas are reconstruction candidates, accepted only on an exact hash match. All ordered outputs, scripts, amounts, native covenant bindings and payload participate in verification.

Only an unbound P2PK or P2PK-ECDSA funding output may be hydrated. Do not recover covenant lineage through this fallback. Derive or omit addresses; never trust archive address/type/acceptance metadata. Ignore archive membership, acceptance time, mass and witness claims. Retain the normalized parent commitment, archive digest, verifier version and reconstruction assumptions in the child's durable evidence.

The child still requires current node acceptance, confirmations, admission fencing and commit-time canonical validation. No parent events are applied and no sibling outputs are imported. Existing reorg undo invalidates the child's effects. No public completeness claim follows from archive availability.

Validation must cover exact V1 parent commitments, changed amounts/scripts/bindings/payload/order/index, wrong ID/network/version, duplicate parents, malformed manifests, file/count/combined evidence bounds, missing archive, covenant output refusal, and a node-accepted child whose parent REST locator returns 404. Contradictory canonical evidence and transport errors must retain the existing failure path. Existing direct-sync, reorg and split publication suites remain required.

Live acceptance uses the already submitted E2E transaction `921b73a207e4c678803704cddf6d170ddff9bd73e75cad451043bc71dbf17ef4`. Reconcile its original request; do not redeploy. A retained QA parent body reproduces the exact funding transaction ID offline, and a changed output amount fails that comparison. This result is feasibility evidence, not a deployed repair.
