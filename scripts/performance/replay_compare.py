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



def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def query_digest(conn, query):
    digest = hashlib.sha256()
    with conn.cursor(name="comparison_rows") as cursor:
        cursor.itersize = 128
        cursor.execute(query)
        for row in cursor:
            encoded = json.dumps(row, sort_keys=True, default=str).encode()
            digest.update(len(encoded).to_bytes(8, "big"))
            digest.update(encoded)
    return digest.hexdigest()


def workload(directory):
    manifest = json.loads((directory / "manifest.json").read_text())
    if manifest.get("format") != "tn10-shadow-archive/1" or not manifest.get("plans"):
        raise ValueError("a nonempty archived workload is required")
    receipts, steps, applies = [], 0, 0
    for entry in manifest["plans"]:
        path = (directory / entry["file"]).resolve()
        if not path.is_relative_to(directory.resolve()) or path.stat().st_size > 64 * 1024 * 1024:
            raise ValueError("archive path or size is invalid")
        raw = path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != entry["sha256"]:
            raise ValueError("archive checksum mismatch")
        plan = json.loads(raw)
        steps += len(plan["steps"])
        applies += sum(step.get("kind") == "apply" for step in plan["steps"])
        receipts.append(hashlib.blake2b(raw, digest_size=32).digest())
    if not applies or len(set(receipts)) != len(receipts):
        raise ValueError("workload must contain transactions and unique plans")
    return receipts, steps


def replay_progress(dsn, receipts):
    import psycopg
    with psycopg.connect(dsn) as conn:
        conn.execute("BEGIN READ ONLY")
        return conn.execute("SELECT count(*),coalesce(sum(step_count),0) FROM shadow_v2.plans WHERE archive_digest=ANY(%s) AND status='completed'", (receipts,)).fetchone()


def snapshot(dsn, queries):
    import psycopg
    with psycopg.connect(dsn) as conn:
        conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        conn.execute("SET LOCAL statement_timeout='30s'")
        identity = conn.execute("SELECT network,instance_id::text,format_version FROM shadow_v2.identity").fetchone()
        checkpoint = conn.execute("SELECT encode(checkpoint_hash,'hex'),checkpoint_score,active_plan,owner_id FROM shadow_v2.control").fetchone()
        digests = {name: query_digest(conn, sql) for name, sql in queries.items()}
        coverage = conn.execute("SELECT seed_manifest,history_start_hash,history_start_score,history_start_ms,source_validated FROM shadow_v2.control").fetchone()
        deferred = query_digest(conn, "SELECT txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status,decoded_at_ms IS NOT NULL FROM indexer_deferred_decodes ORDER BY txid,block_hash")
        acceptance = query_digest(conn, "SELECT kind,txid,block_hash FROM shadow_v2.acceptance_events ORDER BY plan_id,cursor,kind")
        return {"identity": identity, "checkpoint": checkpoint, "digests": digests,
                "coverage_digest": fingerprint(coverage), "deferred_digest": deferred,
                "acceptance_digest": acceptance}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--queries", type=Path, required=True,
                        help="JSON object of named, deterministically ordered SELECT statements")
    parser.add_argument("--reference-binary", required=True)
    parser.add_argument("--candidate-binary", required=True)
    parser.add_argument("--decoder-revision", required=True)
    args = parser.parse_args()
    import psycopg
    queries = json.loads(args.queries.read_text())
    if not isinstance(queries, dict) or not {"balances", "orders", "fees", "utxos"} <= queries.keys():
        raise ValueError("fixture queries must include balances, orders, fees and utxos")
    receipts, expected_steps = workload(args.archive)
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
    if before[0] != before[1] or any(value is not None for value in before[0]["checkpoint"][2:]):
        raise ValueError("reference and candidate must start from equivalent idle restored state")
    if any(replay_progress(dsn, receipts) != (0, 0) for dsn in dsns):
        raise ValueError("workload was already replayed; restore fresh isolated targets")
    archive_tool = Path(__file__).resolve().parents[1] / "shadow-v2" / "archive.py"
    timings = []
    for dsn, binary, enabled in zip(dsns, [args.reference_binary, args.candidate_binary], ["false", "true"]):
        env = dict(os.environ, SHADOW_DATABASE_URL=dsn, SHADOW_INSTANCE_ID=before[0]["identity"][1],
                   SHADOW_RELEVANCE_FILTER=enabled)
        start = time.monotonic()
        subprocess.run([sys.executable, str(archive_tool), "replay", "--input", str(args.archive),
                        "--decoder-revision", args.decoder_revision, "--binary", binary], env=env, check=True)
        timings.append(time.monotonic() - start)
        if replay_progress(dsn, receipts) != (len(receipts), expected_steps):
            raise ValueError("replay did not commit the complete new workload")
    after = [snapshot(dsn, queries) for dsn in dsns]
    equal = after[0] == after[1]
    print(json.dumps({"equal": equal, "reference_replay_seconds": timings[0],
                      "candidate_replay_seconds": timings[1], "before": before[0],
                      "after": after, "queries_sha256": fingerprint(queries),
                      "new_plans_per_target": len(receipts), "new_steps_per_target": expected_steps,
                      "fast_path_admission": "Verify unrelated counts in candidate application timing logs; not inferred from equality.",
                      "measurement": "offline replay elapsed time; not acceptance-to-query latency"}, indent=2))
    if not equal:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
