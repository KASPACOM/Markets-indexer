# Retain a bounded source batch hint during catch-up

Dense historical intervals repeatedly evict the 16-block source cache, retry eight blocks, then succeed with four. The next cycle starts at 16 again. Live measurements show roughly 2.2 seconds of repeated fetch work per generation, before 1.1–3.1 seconds of application and 0.2–0.35 seconds of publication.

Keep the last successful attempted prefix in the writer loop, across source reconnections. Preserve the existing 1–16 block bounds and eviction halving. Probe the next larger size after 64 successful preparations. Failed growth resets to the smaller successful prefix. This is a fetch hint only: checkpoint continuity, removals, transaction evidence and all memory limits stay unchanged.

Test reduction, persistence across cycles, cautious growth, configured ceilings and resumed progress. Measure live node-relative lag separately; this optimization alone does not establish sufficient catch-up throughput. Per-transaction progress SQL remains a separate measured follow-up requiring atomicity tests.
