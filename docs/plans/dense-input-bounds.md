# Dense input processing bounds

The observed 214-transaction canonical plan contained 9,998 inputs and took 58.826 seconds. Of 9,930 inputs in bodies exceeding the plain-path 4 KiB cutoff, three matched retained covenant outputs. The scalar path issued an UPDATE and then a SELECT for absent input outpoints.

## Implementation

- Look up existing input outpoints in pages of 512 while holding the existing writer lock. Skip only the database spend/update pair for proven-absent inputs. Preserve identity requirements, historical input proofs, decoding, spend conflicts and input order.
- Allow plain bodies up to 128 KiB, but cap each database batch at 512 inputs and 256 KiB serialized evidence as well as 128 steps. Oversized or non-plain work falls back to scalar processing rather than being dropped.
- Reduce multi-block source prefixes when their accepted transactions exceed 1,024 inputs or 512 KiB serialized bodies. Keep at least one complete block per plan; existing spooling handles large single blocks. These are scheduling targets, not new rejection limits.
- Preserve canonical order, removal evidence, atomic effects/undo/cursor and verified checkpoint publication.

## Validation

Exercise dense plain transactions, byte/input boundaries, absent-input query avoidance, mixed existing/absent inputs, duplicate inputs, retry/conflict behavior and rollback. Compare complete effects and acceptance evidence. Run hosted Rust and PostgreSQL CI; no full workspace build on the shared VPS.

A successful change must reduce the measured dense workload cost without weakening balance/trading checks. Code tests and live DEV timing are separate evidence. No latency guarantee is inferred from batch size alone.
