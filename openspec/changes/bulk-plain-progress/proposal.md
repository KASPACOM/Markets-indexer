# Batch progress writes for proven plain transfers

The plain-transfer fast path already commits at most 128 proven no-covenant-effect transactions atomically, but calls finish_step once for each transaction. Each call repeats ownership locking, heartbeat/revision updates, cursor updates and one journal insertion. Live dense plans still spend seconds applying thousands of plain transactions.

Keep the existing fence, writer lock, bounded eligibility and acceptance checks. Replace only this branch's repeated progress calls with conditional set-based control/cursor updates and one journal insert that retains every ordinal and sequential revision. Both updates must return a row and exactly N journal rows must be inserted, otherwise the existing transaction rolls back. Derive revisions from the control UPDATE RETURNING result. Retain the scalar finish_step path for every other effect.

No schema or permission change is needed. Tests must cover exact journal/cursor/revision equivalence, 128-step boundaries, partial failures, stale/sealed owners and crash visibility. PostgreSQL 15/16 results and live throughput are separate gates; no checkpoint or evidence can be skipped.

The optimized statement mirrors only finish_step progress with no public effects. Future coordination changes must update both paths and their differential journal tests.
