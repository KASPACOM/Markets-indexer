# Scope replication-role switching to an undo page

During protocol-changing reorgs, DEV serving banks spend roughly four to five seconds reversing projection effects. The current row replay helper changes session_replication_role twice for each undo entry. PostgreSQL discards cached query plans when this setting changes.

A disposable PostgreSQL 16 benchmark with 7,000 stacked undo entries measured a median of 2.279 seconds for the current helper and 1.189 seconds when reverse_page set replica mode once per page. Five runs per variant restored identical rows, undo contents, bank state and byte accounting. Mid-page preimage failures rolled back. This synthetic result does not prove live availability.

Add a serving-bank-only migration that scopes replica mode to reverse_page and lets apply_row preserve an existing replica context. A standalone apply_row invocation must restore its entry setting, including local. Keep invoker security, restricted EXECUTE grants, every explicit bank epoch and preimage check, the existing ordered 128-row/16-MiB page limits, and final FK validation. Do not change canonical ordering, publication fencing, projection coverage or the five-second API freshness limit.

Prove success and caught-error restoration for origin/local/replica; subsequent ordinary trigger/FK behavior; sealed, wrong-epoch and capturing-bank rejection; byte/row/cursor parity; cascade replay; and full-schema projection/recovery parity. Run hosted PostgreSQL 15/16 qualification and required CI before applying the additive migration to DEV serving banks. Keep the prior functions available through the existing rollback release; writer, API and repair workers continue unchanged.

References: [PostgreSQL replication role](https://www.postgresql.org/docs/16/runtime-config-client.html#GUC-SESSION-REPLICATION-ROLE), [function SET restoration](https://www.postgresql.org/docs/16/sql-createfunction.html).
