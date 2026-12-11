# Reuse verified projections across disjoint canonical updates

Live WalletLab testing found that every serving cycle reverses about 7 MiB of derived rows, resets projection watermarks and recomputes the same historical actions. Reversal takes 2.5–4.8 seconds and projection another 1.5–3.5 seconds. The five-second API freshness gate rejects the resulting snapshots. Reorg retries now preserve worker liveness, but do not establish read availability.

Retain an inactive bank's projection overlay only if it was successfully published (exact acknowledgement in canonical bank_progress), remains verified and sealed, shares the exact target reorg epoch, and has less than half the existing 128 MiB undo budget. Prove that no canonical delta table through that frozen target intersects any retained projection undo table. Captured cascade effects are included. Otherwise use the existing complete reversal and rebuild.

Keep all new projection mutations in the same undo journal so a later fallback reverses the complete overlay to its canonical baseline. Continue running projection refreshes, watermark checks, foreign-key validation and the final locked publication fence. Never infer freshness from an unchanged dirty watermark; time-dependent portfolio refresh still runs. A partially rebuilt or unpublished bank cannot take this path.

Tests must cover successful reuse, overlap, reorgs, missing publication acknowledgement, budget fallback, incomplete builds and a new completion appearing after the disjointness check. The real Rust projector full-schema test must exercise a third cycle that reuses the first bank. Keep the five-second API gate unchanged. Measure live publication age and endpoint responses after deployment; periodic fallback and frequent reorgs can still cause outages.
