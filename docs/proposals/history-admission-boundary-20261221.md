# Consume fresh history checks at a canonical boundary

DEV replay windows took 22 to 79 seconds on December 21. History admission starts a node check after one window and immediately returns to live work. The next window can exceed the existing three-second source evidence lifetime, so admission discards the completed check without committing. Repetition can starve a ready history queue.

At an eligible history boundary, replace an already-stale completed observation immediately. Allow up to 250 ms of scheduling time for a healthy source check to finish, without holding a database transaction or ownership lease. If the check remains pending, return to live work and retain the task. This wait never cancels source work or persistence. Keep the existing source freshness check and canonical admission checks.

This targets the observed fast-node/slow-window starvation. A node consistently slower than the scheduling allowance can still prevent history progress during sustained dense windows; expose that limitation and measure it. Do not widen source freshness or claim unconditional catch-up. Keep five-window scheduling, the database rate guard, direct-sync priority, prepared jobs and unresolved coverage.

Regressions must show a fresh check and commit in one boundary, immediate replacement of an expired check, and yielding without cancellation or a receipt when a check remains pending. Existing source mismatch and admission rollback tests remain required. Deploy only the reviewed, tested image, then measure history commits and both backlog directions separately.
