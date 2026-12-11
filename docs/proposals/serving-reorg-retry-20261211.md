# Retry superseded serving snapshots without restarting

The WalletLab DEV run reached the live chain tip, but the serving worker exited repeatedly when a reorg invalidated its unpublished target. The target was also selected before roughly four seconds of projection reversal, followed by projection and constraint validation. Successful builds could therefore already exceed the unchanged five-second read freshness gate.

Treat only expected epoch changes and pending reorg invalidation as retryable supersession. Preserve the final shared reorg lock, projection watermarks, FK validation, checkpoint continuity and all other failures. Never publish the rejected target or reset canonical ownership.

Reverse the inactive bank's old projection effects first, then choose the newest completed target in the current reorg epoch. Wait without rebuilding while invalidation is pending. On supersession, keep durable canonical bank progress, reverse unpublished projection effects on the next attempt and rebase onto a newly eligible completion. The process should remain alive.

Regression cases: a completion arriving during reversal is selected; pending invalidation suppresses expensive work; a reorg during projection returns a retry outcome with no publication; the next attempt publishes a valid target; continuity, projection and constraint failures remain fatal.

This change removes unnecessary target age and restart delays. It does not claim that the remaining projection tail or publication cadence satisfies five seconds. Measure repeated live publications and API reads before resuming funded verification/wrap/trading. Keep market verification and freshness gates enabled.
