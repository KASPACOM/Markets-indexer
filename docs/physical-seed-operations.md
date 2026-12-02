# Physical seed qualification

This procedure implements the [full-copy plan](plans/physical-dev-seed.md).
Successful adoption does not activate live serving. The node, restored volume
and pod require separate reviewed deployment manifests.

## Restore prerequisites

1. Verify the dedicated DEV node's security group and complete the source-database
   isolation canary. The current DEV CNI does not enforce NetworkPolicy.
2. Capture the encrypted standby volume without pausing writers or replication.
   Record the snapshot ID, source image revision and decoder pin.
3. Wait for snapshot completion. Restore to a new encrypted volume on the dedicated
   node. Never mount the source volume into the clone pod.
4. Supply a new UUID and a new 64-character hexadecimal admin password through a
   private Secret. Run `scripts/dev/bootstrap_clone.sh` as UID 999 on the copy
   before starting PostgreSQL. An interrupted bootstrap requires inspection.

Bootstrap renames the database to `markets_v2_dev`, disables inherited login roles
and replication settings, and records `seed_bootstrap.identity`. PostgreSQL then
listens only on loopback. Separate TLS and least-privilege role configuration is
required before writer/API pods connect over the network.

## Attestation and adoption

The seed-tool container requires a read-only root filesystem and these mounts:

- A read-only Downward API volume at `/run/seed-identity` with `pod_uid`, `pod_name`,
  and `namespace` files sourced from metadata. Files must remain root-owned and
  not group/world writable.
- A Kubernetes-bound service-account token and CA at the standard mount. Grant
  only `get` for the named pod, its PVC and its PV. The PV needs a ClusterRole
  restricted by `resourceNames`.
- An owned writable proof directory and `TMPDIR`. Reserve at least two files of
  65 bytes per row in the largest table, plus sorting overhead.

Supply `SHADOW_DATABASE_URL` privately for the local clone connection. Do not give
the pod AWS credentials or the private signing key. From the VPS:

```bash
python3 scripts/dev/attest_clone.py --pod markets-postgres-0 \
  --output /private/new-clone-attestation --signing-key /private/seed-attestor.key
```

The key must match `scripts/dev/seed-attestor.pub`. The attestor reads live
AWS/Kubernetes/source metadata before signing. It rejects changed source runtime,
schema or decoder evidence, wrong lineage, and incomplete snapshots. Mount the
generated identity, attestation and signature read-only in the seed container.
Set `SHADOW_CLONE_ATTESTATION` and `SHADOW_CLONE_SIGNATURE` to their mounted paths.
The signed record expires after 24 hours. Never edit its timestamp.

If the source watcher deployed after capture, the default continuity check rejects
it. An existing signed snapshot confirmation can establish the captured runtime:

```bash
python3 scripts/dev/attest_clone.py --pod markets-postgres-0 \
  --output /private/new-clone-attestation --signing-key /private/seed-attestor.key \
  --capture-confirmation /private/snapshot-confirmation.json \
  --capture-signature /private/snapshot-confirmation.sig
```

Both files are required and the pinned public key must verify the exact bytes.
The confirmation must preserve the original before/after capture observations;
do not manufacture historical observations after a rollout. Capture evidence is
limited to seven days. Source PostgreSQL continuity, live attachment/isolation,
bootstrap bytes and schema/decoder checks still apply. See the
[capture contract](plans/snapshot-runtime-provenance.md). This option does not
relax checkpoint or recovery qualification.

If the exact committed cursor header is absent, the VPS tool can import it only
when two stable node observations agree and its selected parent matches an
existing canonical row in the copy. First review the dry-run evidence:

```bash
python3 scripts/dev/supplement_clone_checkpoint.py \
  --attestation /private/new-clone-attestation/attestation.json \
  --signature /private/new-clone-attestation/attestation.sig > /private/checkpoint-proof.json
# After reviewing the exact score/hash/parent evidence, repeat with --apply.
```

The apply path repeats provenance and node verification and rechecks identity,
cursor and retained parent under database locks. It inserts one header plus an
audit record in `seed_bootstrap.checkpoint_supplements`; the cursor and token
state remain unchanged. Keep the complete audit record with recovery artifacts.
Absent parent evidence, conflicting stored state or repeat imports reject.

Inside the seed-tools container, with `/proof/work` already created:

```bash
/opt/seed/bin/python scripts/shadow-v2/adopt_clone.py inspect-clone \
  --identity /attestation/identity.json --manifest /proof/manifest.json --work /proof/work
/opt/seed/bin/python scripts/shadow-v2/adopt_clone.py seed-adopt-clone \
  --identity /attestation/identity.json --manifest /proof/manifest.json --work /proof/work
```

The image entrypoint already supplies Python and the script. Inspection refuses
to overwrite a manifest. Missing exact checkpoint headers reject the attempt;
use only the checked supplementation path above. Never substitute the latest
stored block or current tip. Pending recovery/decode work, migration drift,
state ahead of the cursor and changed proofs also reject adoption.

Inspection hashes every retained public table and all active UTXOs. Adoption
repeats the proofs before and after installing guards transactionally. These scans
can take hours on the full-size copy. Locks affect only the copy. Verify the
checkpoint remains available from the node before activation.

## Validation boundaries

The `Physical seed qualification` workflow tests PostgreSQL 15/16 and uploads logs
with the tested revision. AWS/Kubernetes fixtures do not certify live networking,
RBAC or attachment. Confirm those with the isolation canary and live readback.

Adoption leaves `ready=false` and `source_validated=false`. The unchanged runtime
must validate TN10 identity, complete a fenced cycle and catch up before the
24-hour observation starts. Use `scripts/dev/compare_api.py` with reviewed nonempty
supported routes. Record lag, memory, WAL, disk growth and V2 restart/reconnect
behavior. Changing source reads and errors do not pass parity. Keep V1 running.
No consumer cutover is included. Scale temporary workloads down after evidence
collection and retain owned artifacts for seven days.

### Large grouped audit records

The proof reader permits up to 192 MiB of canonical row JSON only for
`historical_acceptance_maps`, whose grouped BYTEA evidence expands when encoded
as JSON. Every other table keeps the 8 MiB limit. Neither setting changes the
runtime's transaction or RPC budgets. See the [proof correction](plans/large-clone-proof.md).

Small tables run first. Stderr emits `proof_started`, `proof_progress` and
`proof_complete` records with table, row count and elapsed time. A quota failure
includes table, row ordinal, actual bytes and the bound, but never row contents.
A failed inspection must be rerun; completed-table log lines are progress
observations, not reusable receipts. Generate fresh signed provenance before a
long retry and keep all three full verification passes.

### Retired source standby

If the source standby was deliberately retired after snapshot capture, use
`--retired-source` together with `--capture-confirmation` and `--capture-signature`.
This mode requires the trusted signed capture, a completed encrypted AWS snapshot
with the original source volume identity, and a restored PostgreSQL system ID
matching the capture. The signed capture must still pass its seven-day freshness,
runtime identity, timing and caught-up standby checks.

The attestor checks that the standby StatefulSet has reconciled to zero replicas
and no matching pods remain. It does not silently switch modes when a source query
fails. Missing or active standby control-plane state rejects this mode. The source
volume may have been deleted after retirement; the completed snapshot supplies its
immutable lineage. Evidence records the retired StatefulSet UID/generation and
marks runtime evidence as `signed_capture_retired_source`, rather than claiming a
live source query succeeded.

Live clone attachment, security-group isolation, bootstrap bytes, schema/decoder
compatibility and workload identity remain mandatory. This mode only establishes
provenance for inspection/adoption; it does not mark the seed source-validated,
advance a checkpoint, establish historical completeness or authorize API serving.
