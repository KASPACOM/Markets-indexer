# Repair an audited capacity configuration discontinuity

On December 23, a direct update changed `indexer_deferred_decode_capacity.byte_limit` without emitting a canonical delta. Later source deltas included the new limit in their before-images. Both serving banks retained the old limit, so `delta preimage mismatch: indexer_deferred_decode_capacity` stopped publication. The canonical writer continued while API snapshots aged.

Changing a guarded public row outside its canonical journal is unsafe even when only a configuration field changes. Future capacity changes must use a journalled canonical operation. A local test that checks only unchanged counters does not establish serving replay compatibility.

`repair_capacity_handoff.py` is an explicit incident tool for this known discontinuity. Stop the serving projector before use. Supply the approved old/new limits and exact DEV instance. The tool takes the existing builder and bank locks, refuses the selected or sealed bank, and requires every accounting field to match the first retained capacity event in the next completion. Only `byte_limit` may differ. It calls the existing checked row applicator and preserves the replay cursor, completion sequence, source records and verification status.

Run against the inactive bank after the failed projector has opened it and reversed projections:

```sh
python scripts/shadow-v2/repair_capacity_handoff.py \
  --bank a --expected-instance INSTANCE_UUID \
  --old-limit APPROVED_OLD_BYTES --new-limit APPROVED_NEW_BYTES
```

Connections use the existing `SHADOW_DATABASE_URL` and `SERVING_A_DATABASE_URL` or `SERVING_B_DATABASE_URL` environment variables. Save the returned before/after record. Resume one normal publication cycle. If the second bank encounters the same documented discontinuity after becoming inactive, repeat for that bank. Never change the published bank directly or waive a mismatch in counters, identity or source evidence. Normal replay, projection refresh, constraint verification and publication must succeed before the bank is selected.

Confirm that both banks advance, the API snapshot age decreases, and history remains explicitly incomplete where evidence is missing. This repair does not resolve source disk exhaustion or the canonical writer's separate throughput deficit.
