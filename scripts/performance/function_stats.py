#!/usr/bin/env python3
"""Read-only PostgreSQL shadow-guard function-stat samples and reports.

The sampler never enables tracking, resets counters, or requests a statistics
flush. It only reports `shadow_v2.guard_write` (the row undo-capture trigger)
and `shadow_v2.guard_statement` (the statement fence) when PostgreSQL already
tracks them. Statistics are cumulative across all database work, can arrive
asynchronously, and overlap through nested calls; they are not transaction
latency or SQL-only timings.
"""
import argparse
import json
import math
import os
import time
from pathlib import Path


TARGETS = {
    ("shadow_v2", "guard_write"): {
        "trigger": "shadow_v2_write",
        "role": "row_undo_capture",
    },
    ("shadow_v2", "guard_statement"): {
        "trigger": "shadow_v2_guard",
        "role": "statement_fence",
    },
}
SUPPORTED_MAJOR_VERSIONS = {15, 16}


def json_value(value):
    return value.isoformat() if hasattr(value, "isoformat") else value


def unavailable(reason, provenance, targets):
    return {
        "kind": "function_stats",
        "at_ms": time.monotonic_ns() // 1_000_000,
        "status": "unavailable",
        "unavailable_reason": reason,
        "provenance": provenance,
        "targets": targets,
        "measurement_limit": "No function-stat delta is available; no latency inference is valid.",
    }


def target_catalog(conn):
    rows = conn.execute(
        """SELECT f.oid,n.nspname,f.proname,l.lanname,t.tgname,
                  array_agg(format('%I.%I',tn.nspname,c.relname) ORDER BY tn.nspname,c.relname)
             FROM pg_trigger t
             JOIN pg_class c ON c.oid=t.tgrelid
             JOIN pg_namespace tn ON tn.oid=c.relnamespace
             JOIN pg_proc f ON f.oid=t.tgfoid
             JOIN pg_namespace n ON n.oid=f.pronamespace
             JOIN pg_language l ON l.oid=f.prolang
            WHERE NOT t.tgisinternal AND tn.nspname='public'
              AND n.nspname='shadow_v2'
              AND f.proname IN ('guard_write','guard_statement')
            GROUP BY f.oid,n.nspname,f.proname,l.lanname,t.tgname
            ORDER BY n.nspname,f.proname,t.tgname"""
    ).fetchall()
    found = {}
    for oid, schema, name, language, trigger, tables in rows:
        found.setdefault((schema, name), {"oid": oid, "language": language, "triggers": {}})
        found[(schema, name)]["triggers"][trigger] = list(tables)
    targets = []
    for key, expected in TARGETS.items():
        entry = found.get(key)
        targets.append({
            "schema": key[0], "function": key[1], "role": expected["role"],
            "expected_trigger": expected["trigger"],
            "oid": entry["oid"] if entry else None,
            "language": entry["language"] if entry else None,
            "trigger_tables": entry["triggers"].get(expected["trigger"], []) if entry else [],
        })
    return targets


def sample():
    import psycopg
    with psycopg.connect(os.environ["SHADOW_DATABASE_URL"]) as conn:
        conn.execute("BEGIN READ ONLY")
        conn.execute("SET LOCAL statement_timeout='5s'")
        # A transaction-local snapshot makes all function rows in this sample
        # internally consistent. It does not force writer processes to flush.
        conn.execute("SET LOCAL stats_fetch_consistency='snapshot'")
        version_num, version, track_functions, consistency, database, postmaster, reset = conn.execute(
            """SELECT current_setting('server_version_num')::integer,version(),
                      current_setting('track_functions'),current_setting('stats_fetch_consistency'),
                      current_database(),pg_postmaster_start_time(),
                      (SELECT stats_reset FROM pg_stat_database WHERE datname=current_database())"""
        ).fetchone()
        provenance = {
            "server_version_num": version_num,
            "server_version": version,
            "database": database,
            "postmaster_start_at": json_value(postmaster),
            "database_stats_reset_at": json_value(reset),
            "stats_fetch_consistency": consistency,
            "flush": {
                "requested": False,
                "method": "none",
                "limit": "The sampler never calls pg_stat_force_next_flush; writer statistics may lag.",
            },
        }
        targets = target_catalog(conn)
        major = version_num // 10000
        if major not in SUPPORTED_MAJOR_VERSIONS:
            return unavailable("unsupported_server_version", provenance, targets)
        if any(not target["trigger_tables"] for target in targets):
            return unavailable("expected_shadow_guard_trigger_missing", provenance, targets)
        if track_functions not in {"pl", "all"}:
            return unavailable("track_functions_disabled", provenance, targets)
        oids = [target["oid"] for target in targets]
        rows = conn.execute(
            """SELECT funcid,calls,total_time,self_time
                 FROM pg_stat_user_functions WHERE funcid=ANY(%s)""", (oids,)
        ).fetchall()
        statistics = {oid: {"calls": calls, "total_time_ms": float(total), "self_time_ms": float(self_time)}
                      for oid, calls, total, self_time in rows}
        # This timestamp is a statistics-snapshot provenance marker, not proof
        # that all writer backends have flushed their pending counters.
        snapshot_at = conn.execute("SELECT pg_stat_get_snapshot_timestamp()").fetchone()[0]
        provenance["statistics_snapshot_at"] = json_value(snapshot_at)
        missing = [target["function"] for target in targets if target["oid"] not in statistics]
        if missing:
            return unavailable("tracked_function_row_absent", provenance, targets)
        for target in targets:
            target.update(statistics[target["oid"]])
        return {
            "kind": "function_stats",
            "at_ms": time.monotonic_ns() // 1_000_000,
            "status": "available",
            "provenance": provenance,
            "targets": targets,
            "measurement_limit": "Cumulative function counters across all work; totals overlap and do not prove per-transaction latency.",
        }


def report(samples):
    samples = list(samples)
    if not samples:
        raise ValueError("at least one function_stats sample is required")
    if any(sample.get("kind") != "function_stats" for sample in samples):
        raise ValueError("report accepts only function_stats samples")
    if any(sample.get("status") != "available" for sample in samples):
        reasons = sorted({sample.get("unavailable_reason", "unknown") for sample in samples
                          if sample.get("status") != "available"})
        return {"available": False, "reason": "sample_unavailable", "unavailable_reasons": reasons,
                "measurement_limit": "No counter delta is reported when tracking or target evidence is insufficient."}
    if len(samples) < 2:
        return {"available": False, "reason": "insufficient_samples",
                "measurement_limit": "At least two compatible samples are required for a cumulative delta."}
    if any(not isinstance(sample.get("at_ms"), int) for sample in samples):
        raise ValueError("sample at_ms must be an integer")
    if any(right["at_ms"] <= left["at_ms"] for left, right in zip(samples, samples[1:])):
        raise ValueError("samples must have strictly increasing monotonic at_ms")
    first, last = samples[0], samples[-1]
    provenance_keys = ("server_version_num", "database", "postmaster_start_at", "database_stats_reset_at")
    if any(sample["provenance"].get(key) != first["provenance"].get(key)
           for sample in samples for key in provenance_keys):
        return {"available": False, "reason": "counter_reset_or_server_restart",
                "measurement_limit": "A reset or restart provenance change invalidates cumulative deltas."}
    first_targets = {(target["schema"], target["function"]): target for target in first["targets"]}
    last_targets = {(target["schema"], target["function"]): target for target in last["targets"]}
    if set(first_targets) != set(TARGETS) or set(last_targets) != set(TARGETS):
        return {"available": False, "reason": "target_scope_changed",
                "measurement_limit": "Exact guard-function scope must remain stable."}
    deltas = []
    for key in sorted(TARGETS):
        before, after = first_targets[key], last_targets[key]
        if before.get("oid") != after.get("oid") or before.get("trigger_tables") != after.get("trigger_tables"):
            return {"available": False, "reason": "target_scope_changed",
                    "measurement_limit": "Function identity or guarded-table scope changed."}
        delta = {field: after[field] - before[field] for field in ("calls", "total_time_ms", "self_time_ms")}
        if any(not math.isfinite(value) or value < 0 for value in delta.values()):
            return {"available": False, "reason": "counter_reset_or_missing_statistics",
                    "measurement_limit": "Decreasing or invalid cumulative counters are not comparable."}
        deltas.append({"schema": key[0], "function": key[1], "role": TARGETS[key]["role"], **delta})
    return {
        "available": True,
        "sample_duration_ms": last["at_ms"] - first["at_ms"],
        "function_deltas": deltas,
        "overlap": {
            "present": True,
            "rule": "Do not sum total_time_ms or subtract self_time_ms across functions; nested guard/fence calls overlap.",
        },
        "measurement_limit": "Function statistics cover all tracked calls in the database interval, not a transaction, SQL statement, or acceptance-to-query latency.",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, help="JSONL samples produced by this script")
    args = parser.parse_args()
    if args.report:
        with args.report.open() as stream:
            result = report(json.loads(line) for line in stream if line.strip())
    else:
        result = sample()
    print(json.dumps(result, indent=2, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
