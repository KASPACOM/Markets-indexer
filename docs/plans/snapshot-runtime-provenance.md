# Runtime provenance across source deployments

The isolated snapshot contains the runtime revision observed at capture. A later
source deployment should not force another physical snapshot when signed capture
evidence already establishes that revision. The existing attestor rejects this
case because it requires the current watcher to predate the snapshot.

## Admission contract

Keep the current live-continuity path as the default. Add an explicit optional
capture-confirmation file and signature, verified with the repository's pinned
Ed25519 public key. No caller-supplied verification key or unsigned fallback.

Read bounded regular files once, verify and parse those same bytes, and reject
duplicate JSON keys and non-finite numbers. The signed confirmation must bind:

- The AWS snapshot ID, source volume, account, encryption and capture timestamp.
- A capture observation immediately before the snapshot and a completed capture
  observation immediately after it, within a 60-second interval.
- The same watcher UID, start time and source image at both observations. The
  confirmation follows capture; the watcher started before it.
- The recorded source and decoder revisions in the clone bootstrap identity.
- The still-running source PostgreSQL pod UID, system identifier and start time.
  Source PostgreSQL restart or volume replacement still rejects this path.

Require a caught-up standby at capture and limit capture evidence to seven days.
Live AWS attachment, encryption, isolated-node security group, bootstrap bytes
and decoder/schema compatibility checks remain mandatory. Include the verified
capture record and its digest in the new clone attestation. Its normal 24-hour
expiration remains unchanged.

This establishes historical runtime identity only. It does not certify the exact
checkpoint, unfinished recovery, retained-row proofs, node admission or API parity.
The source keeps running and receives normal deployments throughout the process.

## Validation and rollout

Exercise valid capture after a source rollout and reject wrong signatures,
changed signed bytes, malformed/oversized files, snapshot or image mismatches,
invalid observation order, changed watcher/PG identity and stale evidence.
Preserve every existing attachment/isolation/compatibility test in both modes.

Land the plan, attestor implementation and tests as a stack. Run the PostgreSQL
15/16 qualification workflow and independent review before using the new path.
No database mutation or permission expansion is part of this change.
