#!/usr/bin/env python3
"""Read-only storage/WAL/lock sample for the isolated replay database."""
import json
import os
import time


def main():
    import psycopg
    with psycopg.connect(os.environ["SHADOW_DATABASE_URL"]) as conn:
        conn.execute("BEGIN READ ONLY")
        conn.execute("SET LOCAL statement_timeout='5s'")
        database_bytes = conn.execute("SELECT pg_database_size(current_database())").fetchone()[0]
        wal_bytes = conn.execute("SELECT wal_bytes FROM pg_stat_wal").fetchone()[0]
        lock_waiters = conn.execute("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'").fetchone()[0]
        table_bytes, index_bytes, dead_rows = conn.execute("SELECT coalesce(sum(pg_table_size(relid)),0),coalesce(sum(pg_indexes_size(relid)),0),coalesce(sum(n_dead_tup),0) FROM pg_stat_user_tables").fetchone()
        print(json.dumps({"kind": "storage", "at_ms": time.monotonic_ns() // 1_000_000,
                          "database_bytes": database_bytes, "wal_bytes": int(wal_bytes),
                          "table_bytes": int(table_bytes), "index_bytes": int(index_bytes),
                          "estimated_dead_rows": int(dead_rows), "lock_waiters": lock_waiters,
                          "wal_scope": "PostgreSQL cluster cumulative counter; compare deltas and resets"}))


if __name__ == "__main__":
    main()
