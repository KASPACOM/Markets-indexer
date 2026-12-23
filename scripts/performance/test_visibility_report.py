import unittest
from visibility_report import report


class VisibilityReportTests(unittest.TestCase):
    def test_incomplete_transactions_cannot_pass(self):
        events = [{"kind": "accepted", "txid": "missing", "at_ms": 0}]
        result = report(events)
        self.assertIsNone(result["p95_ms"])
        self.assertFalse(result["latency_and_endpoint_gate"])
        self.assertEqual(result["unresolved"], ["missing"])

    def test_http_success_without_verified_effects_is_rejected(self):
        with self.assertRaises(ValueError):
            report([{"kind": "accepted", "txid": "a", "at_ms": 0},
                    {"kind": "visible", "txid": "a", "at_ms": 1}])

    def test_cohort_duration_queue_and_visibility(self):
        events = [{"kind": "queue", "at_ms": 0, "pending": 1, "oldest_age_ms": 10},
                  {"kind": "accepted", "txid": "a", "at_ms": 1},
                  {"kind": "visible", "txid": "a", "at_ms": 501, "verified": True},
                  {"kind": "queue", "at_ms": 3_600_000, "pending": 0, "oldest_age_ms": 0}]
        result = report(events)
        self.assertEqual(result["p95_ms"], 500)
        self.assertTrue(result["latency_and_endpoint_gate"])
        events[-1]["pending"] = 2
        self.assertFalse(report(events)["latency_and_endpoint_gate"])

    def test_duplicate_acceptance_and_wrong_clock_rejected(self):
        for events in [
            [{"kind": "accepted", "txid": "a", "at_ms": 1}] * 2,
            [{"kind": "accepted", "txid": "a", "at_ms": 2},
             {"kind": "visible", "txid": "a", "at_ms": 1, "verified": True}],
        ]:
            with self.assertRaises(ValueError):
                report(events)

    def test_two_seconds_is_an_outlier_not_a_cancellation(self):
        result = report([{"kind": "accepted", "txid": "a", "at_ms": 0},
                         {"kind": "visible", "txid": "a", "at_ms": 2500, "verified": True}])
        self.assertEqual(result["visible"], 1)
        self.assertEqual(result["outliers_over_2s"], [{"txid": "a", "latency_ms": 2500}])

    def test_missing_work_not_hidden_in_resolved_percentile(self):
        result = report([{"kind": "accepted", "txid": "a", "at_ms": 0},
                         {"kind": "accepted", "txid": "b", "at_ms": 1},
                         {"kind": "visible", "txid": "a", "at_ms": 10, "verified": True}])
        self.assertEqual(result["resolved_only_p95_ms"], 10)
        self.assertIsNone(result["p95_ms"])

    def test_queue_sample_must_cover_late_unresolved_acceptance(self):
        result = report([
            {"kind": "queue", "at_ms": 0, "pending": 1, "oldest_age_ms": 10},
            {"kind": "accepted", "txid": "visible", "at_ms": 1},
            {"kind": "visible", "txid": "visible", "at_ms": 2, "verified": True},
            {"kind": "queue", "at_ms": 3_600_000, "pending": 0, "oldest_age_ms": 0},
            {"kind": "accepted", "txid": "late", "at_ms": 3_600_001},
        ])
        self.assertFalse(result["queue_endpoint_gate"])
        self.assertEqual(result["unresolved"], ["late"])


if __name__ == "__main__":
    unittest.main()
