# Adaptive shadow source preparation

## Observed failure

On December 10, 2026, the TN10 writer repeatedly rejected the next window after checkpoint 633926490. A read-only node probe found a continuous selected-parent path and all 3,804 accepted bodies. The 16-block prefix fetched 31 blocks containing 4,215 unique transactions. Their minimum cache charge, before body allocations, was 34,592,768 bytes against the fixed 33,554,432-byte join cache.

FIFO eviction removed evidence before validation. Retrying the same prefix could never complete. Reducing the live batch to four restored checkpoint advancement without skipping transactions or changing the memory bound.

## Change

Expose whether a preparation cache evicted an entry. Return a distinct capacity error when it does. Retry the same committed anchor with smaller addition prefixes: 16, 8, 4, 2, 1. Each attempt obtains fresh node evidence and preserves all removals. A smaller requested starting batch follows the same halving rule.

Only cache eviction triggers fallback. Missing bodies, invalid links, wrong networks, RPC failures and other validation errors retain their existing failure behavior. A single addition that cannot fit fails explicitly. No retry writes state; normal ownership and checkpoint rechecks still occur after preparation succeeds.

## Verification

Exercise the Borsh source adapter with a constrained cache: oversized valid prefix, exact suffix continuation, full ordered removals, invalid path, missing body, and an oversized single addition. Keep existing transaction-cache eviction tests. Hosted CI must pass before deployment. Live validation checks advancing checkpoints, source age, API admission and lag against TN10. This change does not establish missing historical coverage or implement token mint admission.
