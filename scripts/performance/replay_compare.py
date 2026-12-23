#!/usr/bin/env python3
"""Replay identical archived plans into two pre-restored isolated databases.

No database creation, restoration, routing or deletion is performed. Both DSNs
must be supplied through environment variables. Queries are supplied by the
fixture owner and executed in read-only snapshots, preserving row order.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import psycopg


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def snapshot(dsn, queries):
    with psycopg.connect(dsn) as conn:
        conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        conn.execute("SET LOCAL statement_timeout='30s'")
        identity = conn.execute("SELECT network,instance_id::text,format_version FROM shadow_v2.identity").fetchone()
        checkpoint = conn.execute("SELECT encode(checkpoint_hash,'hex'),checkpoint_score,active_plan FROM shadow_v2.control").fetchone()
        digests = {name: fingerprint(conn.execute(sql).fetchall()) for name, sql in queries.items()}
        return {"identity": identity, "checkpoint": checkpoint, "digests": digests}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--queries", type=Path, required=True,
                        help="JSON object of named, deterministically ordered SELECT statements")
    parser.add_argument("--reference-binary", required=True)
    parser.add_argument("--candidate-binary", required=True)
    parser.add_argument("--decoder-revision", required=True)
    args = parser.parse_args()
    queries = json.loads(args.queries.read_text())
    if not isinstance(queries, dict) or not {"balances", "orders", "fees", "utxos"} <= queries.keys():
        raise ValueError("fixture queries must include balances, orders, fees and utxos")
    dsns = [os.environ["REFERENCE_DATABASE_URL"], os.environ["CANDIDATE_DATABASE_URL"]]
    if dsns[0] == dsns[1]:
        raise ValueError("reference and candidate require separate databases")
    # DSN spellings can alias one database: compare server/database identity too.
    physical = []
    for dsn in dsns:
        with psycopg.connect(dsn) as conn:
            conn.execute("BEGIN READ ONLY")
            physical.append(conn.execute("SELECT system_identifier::text,current_database() FROM pg_control_system()").fetchone())
    if physical[0] == physical[1]:
        raise ValueError("reference and candidate resolve to the same database")
    before = [snapshot(dsn, queries) for dsn in dsns]
    if before[0] != before[1] or before[0]["checkpoint"][2] is not None:
        raise ValueError("reference and candidate must start from equivalent idle restored state")
    archive_tool = Path(__file__).resolve().parents[1] / "shadow-v2" / "archive.py"
    timings = []
    for dsn, binary, enabled in zip(dsns, [args.reference_binary, args.candidate_binary], ["false", "true"]):
        env = dict(os.environ, SHADOW_DATABASE_URL=dsn, SHADOW_INSTANCE_ID=before[0]["identity"][1],
                   SHADOW_RELEVANCE_FILTER=enabled)
        start = time.monotonic()
        subprocess.run([sys.executable, str(archive_tool), "replay", "--input", str(args.archive),
                        "--decoder-revision", args.decoder_revision, "--binary", binary], env=env, check=True)
        timings.append(time.monotonic() - start)
    after = [snapshot(dsn, queries) for dsn in dsns]
    equal = after[0] == after[1]
    print(json.dumps({"equal": equal, "reference_replay_seconds": timings[0],
                      "candidate_replay_seconds": timings[1], "before": before[0],
                      "after": after, "queries_sha256": fingerprint(queries),
                      "measurement": "offline replay elapsed time; not acceptance-to-query latency"}, indent=2))
    if not equal:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
