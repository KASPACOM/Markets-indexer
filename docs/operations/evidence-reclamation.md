# Evidence capacity and reclamation delivery

DEV retains relevant protocol history and unknown evidence. Neither a full
logical budget nor an active plan authorizes deleting that evidence. The hard
budget remains enabled. Off-host backups and additional storage costs are deferred.

## Delivery order

1. Export capacity from the canonical database in serving metrics and the
   independent probe. Report direct-node lag without depending on REST ingestion.
2. Verify a local format-2 recovery base by restoring it into an isolated database.
3. Retire completed execution undo in bounded transactions after both serving
   banks and the recovery base cover it. Keep all source steps and acceptance
   evidence until the separate classification/dependency proof permits removal.
4. Classify unrelated evidence using positive proofs. Unknown and required
   ancestry remain pinned. Seven days is a minimum window, not deletion authority.
5. Improve canonical transfer while preserving ordered preimages and publication
   checks. Measure canonical and published catch-up separately.

## Gates

The cleanup transaction must recheck instance/decoder identity, the active plan,
bank progress, recovery base and exact byte accounting under the canonical lock.
Its recovery floor, audit record, deletions and accounting commit together.
An unavailable prerequisite produces a blocked result, not a bypass.

Use one low-priority worker, at most 128 rows or 8 MiB per transaction and a
250 ms lock timeout. Failures yield to ingestion. Never clear ownership, reset
retained-byte accounting, delete public blocks or run routine VACUUM FULL.

Test concurrency, interrupted commits, stale ownership, missing bank progress,
source-unavailable restore and new transaction sync during history catch-up.
Measure reusable database space separately from filesystem free space. A live
canary precedes automatic cleanup; 24-hour stability remains an observation gate.

## First implementation boundary

The first mutation path retires **block-table undo only**. All source steps,
semantic undo, acceptance receipts and public protocol tables remain intact.
This releases consumed execution data without claiming that unknown transaction
bodies are unrelated. General raw-body retirement remains blocked by dependency
closure and source-unavailable reconstruction proof.

Install `scripts/hetzner/undo_retention.sql` explicitly on format 2, after the
serving worker has its undo-floor checks. Create a base with
`scripts/shadow-v2/split_snapshot.py backup`, restore it to a new isolated
canonical database, and retain the generated restore receipt. A checksum alone
cannot register a verified base. The restored canonical database retains an
unfinished plan and exact cursor but has readiness and source admission cleared.
Resume under normal takeover/admission, then seed **empty** serving databases
with `serving.py seed --recovery-base`. Normal seed still rejects completed history.

Register the verified base with `retire_undo.py register --base DIR --receipt FILE`.
The returned base key identifies the instance, decoder, completion and local
artifacts. Run `retire_undo.py run --base-key KEY` for a report. Add `--apply` only
after the isolated restoration and deletion rehearsal pass. Artifact disappearance
or changes stop the worker. Keep the local base; do not delete it while it
supports a retirement floor. A replacement needs its own restore receipt.

For a full-volume drill, use a separate PostgreSQL **instance**, with a dedicated
data directory and loopback port. A second database in the live instance shares
transaction and vacuum resources. In the DEV drill, the long restore transaction
held the oldest snapshot horizon while dead control-row versions accumulated;
the horizon advanced and vacuum caught up after that test was stopped. Preserve
the single-transaction restore validation instead of committing an unchecked copy.
Keep the drill's CPU, memory, disk reserve, and lifetime bounded. Create required
ACL role names with `NOLOGIN` and use a new private administrator credential.
No live service may point to the restored instance. Reclaim its disposable data
directory only after qualification processes have stopped; retain the registered
backup files and restore receipt that support the recovery floor.

`025_identity_pending_count.sql` is an explicit transaction on canonical and both
banks. It initializes the exact pending-identity predicate and uses an ALWAYS
trigger so bank replay updates it even with ordinary triggers disabled. It copies
the existing control table's read/update grants. Old databases keep the count
query fallback. Bank seed reinitializes this private counter after public COPY.

The node probe requires `scripts/hetzner/requirements.txt` in the host virtualenv.
`MARKETS_NODE_JSON_RPC` selects the trusted TN10 JSON wRPC listener; its default
is the existing node at `ws://65.108.107.30:18210`. The probe verifies TN10,
node synchronization and matching head/header identity. It takes score and time
from that one header. It never uses the auxiliary REST database as a lag gate.
