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
COUNTER_FIELDS = ("calls", "total_time_ms", "self_time_ms")
RESET_PROVENANCE_KEYS = (
    "server_version_num",
    "database",
    "postmaster_start_at",
    "database_stats_reset_at",
)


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


def incompatible_report(reason, measurement_limit):
    return {
        "available": False,
        "reason": reason,
        "measurement_limit": measurement_limit,
    }


def valid_counter(value):
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(value)
        and value >= 0
    )


def target_map(sample):
    """Validate one complete sample before it participates in any interval."""
    provenance = sample.get("provenance")
    if not isinstance(provenance, dict) or any(key not in provenance for key in RESET_PROVENANCE_KEYS):
        return None, "invalid_sample_provenance"
    if provenance.get("track_functions") not in {"pl", "all"}:
        return None, "track_functions_disabled_or_changed"

    targets = sample.get("targets")
    if not isinstance(targets, list):
        return None, "invalid_target_set"
    found = {}
    for target in targets:
        if not isinstance(target, dict):
            return None, "invalid_target_set"
        key = (target.get("schema"), target.get("function"))
        if key in found:
            return None, "duplicate_target"
        expected = TARGETS.get(key)
        if expected is None:
            return None, "target_scope_changed"
        if target.get("role") != expected["role"] or target.get("expected_trigger") != expected["trigger"]:
            return None, "target_scope_changed"
        oid = target.get("oid")
        if isinstance(oid, bool) or not isinstance(oid, int) or oid <= 0:
            return None, "invalid_target_identity"
        language = target.get("language")
        if not isinstance(language, str) or not language:
            return None, "invalid_target_identity"
        tables = target.get("trigger_tables")
        if (
            not isinstance(tables, list)
            or not tables
            or any(not isinstance(table, str) or not table for table in tables)
            or len(set(tables)) != len(tables)
        ):
            return None, "invalid_target_scope"
        if any(not valid_counter(target.get(field)) for field in COUNTER_FIELDS):
            return None, "invalid_target_counter"
        found[key] = target
    if set(found) != set(TARGETS):
        return None, "target_scope_changed"
    return found, None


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
            "track_functions": track_functions,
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

    validated = []
    for sample in samples:
        targets, reason = target_map(sample)
        if reason:
            return incompatible_report(reason, "Every sample must contain one valid exact guard-function target set.")
        validated.append((sample, targets))

    for (before_sample, before_targets), (after_sample, after_targets) in zip(validated, validated[1:]):
        if any(
            after_sample["provenance"][key] != before_sample["provenance"][key]
            for key in RESET_PROVENANCE_KEYS
        ):
            return incompatible_report(
                "counter_reset_or_server_restart",
                "An adjacent reset or restart provenance change invalidates cumulative deltas.",
            )
        if after_sample["provenance"]["track_functions"] != before_sample["provenance"]["track_functions"]:
            return incompatible_report(
                "track_functions_disabled_or_changed",
                "Function-stat tracking scope changed between adjacent samples.",
            )
        for key in TARGETS:
            before, after = before_targets[key], after_targets[key]
            if any(before[field] != after[field] for field in ("oid", "language", "trigger_tables")):
                return incompatible_report(
                    "target_scope_changed",
                    "Function identity or guarded-table scope changed between adjacent samples.",
                )
            if any(after[field] < before[field] for field in COUNTER_FIELDS):
                return incompatible_report(
                    "counter_reset_or_missing_statistics",
                    "An adjacent cumulative counter decreased or disappeared; no interval delta is comparable.",
                )

    first, first_targets = validated[0]
    last, last_targets = validated[-1]
    deltas = []
    for key in sorted(TARGETS):
        before, after = first_targets[key], last_targets[key]
        delta = {field: after[field] - before[field] for field in COUNTER_FIELDS}
        deltas.append({"schema": key[0], "function": key[1], "role": TARGETS[key]["role"], **delta})
    return {
        "available": True,
        "sample_duration_ms": last["at_ms"] - first["at_ms"],
        "function_deltas": deltas,
        "overlap": {
            "present": True,
            "rule": "Do not sum total_time_ms or subtract self_time_ms across functions; nested guard/fence calls overlap.",
        },
        "reset_detection": {
            "observed": "No adjacent reset/restart provenance change or counter decrease was observed.",
            "limit": "pg_stat_reset_single_function_counters can reset and reaccumulate between samples without changing database_stats_reset_at; that case is not detectable here.",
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
