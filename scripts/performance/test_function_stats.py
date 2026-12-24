#!/usr/bin/env python3
"""Regression tests for guard-function statistics report eligibility."""
import copy
import importlib.util
from pathlib import Path
import unittest


SPEC = importlib.util.spec_from_file_location(
    "function_stats", Path(__file__).with_name("function_stats.py")
)
function_stats = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(function_stats)


def sample(at_ms, write=(10, 50.0, 30.0), statement=(4, 20.0, 10.0), reset="2026-12-24T00:00:00+00:00"):
    targets = []
    for schema, name in (("shadow_v2", "guard_write"), ("shadow_v2", "guard_statement")):
        calls, total, self_time = write if name == "guard_write" else statement
        targets.append({
            "schema": schema,
            "function": name,
            "role": function_stats.TARGETS[(schema, name)]["role"],
            "expected_trigger": function_stats.TARGETS[(schema, name)]["trigger"],
            "oid": 101 if name == "guard_write" else 102,
            "language": "plpgsql",
            "trigger_tables": ["public.blocks"],
            "calls": calls,
            "total_time_ms": total,
            "self_time_ms": self_time,
        })
    return {
        "kind": "function_stats",
        "at_ms": at_ms,
        "status": "available",
        "provenance": {
            "server_version_num": 160016,
            "database": "isolated_shadow",
            "postmaster_start_at": "2026-12-24T00:00:00+00:00",
            "database_stats_reset_at": reset,
            "track_functions": "pl",
        },
        "targets": targets,
    }


class FunctionStatisticsReportTest(unittest.TestCase):
    def test_disabled_tracking_remains_unavailable(self):
        first = sample(100)
        first["status"] = "unavailable"
        first["unavailable_reason"] = "track_functions_disabled"
        result = function_stats.report([first])
        self.assertFalse(result["available"])
        self.assertEqual(result["reason"], "sample_unavailable")
        self.assertEqual(result["unavailable_reasons"], ["track_functions_disabled"])

    def test_reset_provenance_invalidates_delta(self):
        result = function_stats.report([
            sample(100), sample(200, write=(13, 65.0, 38.0), statement=(5, 27.0, 14.0),
                                reset="2026-12-24T00:10:00+00:00"),
        ])
        self.assertFalse(result["available"])
        self.assertEqual(result["reason"], "counter_reset_or_server_restart")

    def test_decreasing_counter_is_not_treated_as_a_delta(self):
        result = function_stats.report([
            sample(100), sample(200, write=(1, 4.0, 2.0), statement=(5, 27.0, 14.0)),
        ])
        self.assertFalse(result["available"])
        self.assertEqual(result["reason"], "counter_reset_or_missing_statistics")

    def test_intermediate_counter_drop_cannot_be_hidden_by_recovery(self):
        result = function_stats.report([
            sample(100),
            sample(200, write=(1, 4.0, 2.0), statement=(5, 27.0, 14.0)),
            sample(300, write=(20, 100.0, 60.0), statement=(8, 45.0, 24.0)),
        ])
        self.assertFalse(result["available"])
        self.assertEqual(result["reason"], "counter_reset_or_missing_statistics")

    def test_overlapping_scopes_are_kept_separate(self):
        first = sample(100)
        second = sample(200, write=(13, 65.0, 38.0), statement=(5, 27.0, 14.0))
        result = function_stats.report([first, second])
        self.assertTrue(result["available"])
        self.assertEqual(result["sample_duration_ms"], 100)
        self.assertEqual(
            {(entry["function"], entry["calls"]) for entry in result["function_deltas"]},
            {("guard_write", 3), ("guard_statement", 1)},
        )
        self.assertNotIn("aggregate_undo_time_ms", result)
        self.assertTrue(result["overlap"]["present"])
        self.assertIn("Do not sum", result["overlap"]["rule"])

    def test_missing_target_scope_is_unavailable(self):
        incomplete = copy.deepcopy(sample(100))
        incomplete["targets"] = incomplete["targets"][:1]
        result = function_stats.report([incomplete, sample(200)])
        self.assertFalse(result["available"])
        self.assertEqual(result["reason"], "target_scope_changed")

    def test_intermediate_scope_drift_cannot_be_hidden_by_recovery(self):
        middle = sample(200, write=(13, 65.0, 38.0), statement=(5, 27.0, 14.0))
        middle["targets"][0]["trigger_tables"].append("public.orders")
        result = function_stats.report([
            sample(100),
            middle,
            sample(300, write=(20, 100.0, 60.0), statement=(8, 45.0, 24.0)),
        ])
        self.assertFalse(result["available"])
        self.assertEqual(result["reason"], "target_scope_changed")

    def test_duplicate_targets_are_rejected(self):
        first = sample(100)
        first["targets"].append(copy.deepcopy(first["targets"][0]))
        result = function_stats.report([first, sample(200)])
        self.assertFalse(result["available"])
        self.assertEqual(result["reason"], "duplicate_target")

    def test_invalid_counter_is_rejected(self):
        first = sample(100)
        first["targets"][0]["calls"] = True
        result = function_stats.report([first, sample(200)])
        self.assertFalse(result["available"])
        self.assertEqual(result["reason"], "invalid_target_counter")


if __name__ == "__main__":
    unittest.main()
