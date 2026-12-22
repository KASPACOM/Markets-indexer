# Canonical coordination latency and expired preparation

Live read-only measurement on December 22: an unkeyed control read scanned
2,904 buffers in 18.185 ms; the singleton-key lookup used 13 buffers in 0.031 ms.
The control table has one live row but accumulated heap pages. Canonical
acquisition, completion and consumer acknowledgement still use unkeyed access.

Use the enforced singleton key in these paths without changing locks, epochs,
consumer checks, undo or publication. Preserve existing function permissions.

Prepared work expires after 30 seconds. When slow application ages queued work,
discard it before reconciliation and ownership acquisition, reset the speculative
pipeline and fetch fresh evidence immediately. This is a normal refresh, not an
application failure requiring exponential backoff. Recheck age under the lock;
never extend the timestamp or admit expired evidence. Add phase timings to separate
application, admission and final verification in subsequent profiling.

Keep block-count, byte, memory and confirmation limits unchanged. Test stale
admission and rollback, run balance/order/reorg fixtures, and measure DEV again.
The under-two-second goal means node acceptance to query visibility, and cannot
be inferred from a fast database statement or a healthy API.
