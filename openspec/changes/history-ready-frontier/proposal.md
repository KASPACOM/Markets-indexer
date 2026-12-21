# Restore useful history progress

The history claim function spends roughly 126 seconds selecting two jobs from the current DEV backlog. It probes earlier pending covenant families separately for each queued transaction while holding the history-control lock. Prepared corrections wait behind that work.

Compute the earliest pending sequence per family once per claim snapshot, then exclude blocked candidates with a set-based join. Keep the existing family ordering, retry dates, two-worker lease bound, byte/work limits, canonical ownership, and source evidence checks. Missing roots and their dependent descendants remain pending; unrelated eligible jobs can acquire leases.

A read-only candidate query on the live backlog took 247 ms. Validate the complete function on disposable databases, including 60,000 blocked descendants, multiple families, lease expiry, restricted roles, and concurrent owners. Compare actual claim and commit rates after rollout rather than treating a fast SELECT as recovery success.

Preserve parent fetch errors and retry the failed input, incorporating the reviewed PR173 changes. Explicit 404s remain unverified; network failures must not be mislabeled as missing evidence. Do not invent parent records or bypass transaction authentication.

Roll out the replacement history function transactionally after reviewed, passing CI. Keep its previous definition for rollback. Deploy the tested source image for parent collection. Verify unrelated repairs complete, unresolved evidence stays visible, and the total backlog shrinks without live/API regression. Historical completeness and 24-hour latency acceptance remain separate gates.
