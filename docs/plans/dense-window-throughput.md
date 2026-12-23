# Restore dense-window throughput

The December 22 investigation found that the 1,024-input/512-KiB source work target repeatedly shrank 16-block windows to one block. The hour before deployment advanced 95 minutes of chain history; the following hour advanced six minutes. Dense workload variation is a confounder, so these observations do not predict the benefit of a larger target.

Make only these scheduling targets configurable. Preserve the existing defaults until qualification. Parse positive bounded values once per source connection, before network access. Keep the 16-block ceiling, byte/cache/spool budgets, acceptance ordering, confirmation predicate, atomic state/undo/cursor and reorg handling unchanged. A valid single block remains eligible for the existing overflow/spool path.

Candidate DEV values: 16,384 inputs and 8 MiB per multi-block window. Operational maximums: 65,536 inputs and 32 MiB. These are scheduling targets, not a way to increase hard memory or plan limits. The existing smaller-prefix retry continues when another budget is reached.

Qualify the same captured dense transactions in small and larger windows in isolated databases. Compare final state and acceptance evidence, record total elapsed time and per-window duration, and run source sizing and recovery tests. Measure live chain-time progress per wall second, public read latency and publication separately. Roll back the two environment values if throughput or API responsiveness worsens. Do not blanket-revert the absent-input query optimization.

Environment variables:

- `SHADOW_WINDOW_INPUT_TARGET`: default 1024, range 1..65536.
- `SHADOW_WINDOW_BODY_BYTES_TARGET`: default 524288, range 1..33554432.

Missing variables use defaults. Empty, malformed, zero, negative and out-of-range values fail before connection. Configuration changes require restarting the writer. No data deletion or retention activation is included.
