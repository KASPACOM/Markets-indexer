# Avoid mutation transactions for rejected plain batches

The split writer attempts plain-transfer batching before scalar application.
Previously even an anchor or clearly covenant-related body opened a transaction,
acquired the ownership fence, updated its heartbeat, acquired the writer lock,
then rolled back after rejecting the first body. Scalar fallback immediately
repeated those checks in a second transaction.

Read the first bounded body without mutation authority. If its shape cannot use
plain batching, return zero and let the existing scalar path validate ownership
and apply it. Eligible work still enters the existing transaction, rereads its
prefix and performs all ownership, cursor, acceptance, dependency and effect
checks. The speculative read never authorizes or applies a write.

This intentionally permits an ineligible probe to return zero for a stale epoch;
the caller must still invoke fenced scalar application. Both production callers
do that. Tests hold the control lock to distinguish the read-only rejection from
real batch admission, and verify that stale fallback cannot mutate state.

A previous experiment grouped scalar commits. Its first DEV sample was slower
(20.6 versus 22.1 chain-score increments/second), so grouping was disabled pending
a repeat baseline. This change retains the original scalar commit behavior and
only removes wasted batch-admission transactions.

Validation requires existing plain-batch parity/rollback/reorg tests on PostgreSQL
15/16, the new lock tests, hosted verification and independent review. A bounded
DEV trial compares catch-up and repeated discovery, covenant, orderbook, valid
quote and spendable-output reads. Keep the change only if throughput improves
without a material read regression. Read tests do not establish signed-fill proof.
