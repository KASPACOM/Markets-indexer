import unittest
from health_probe import assess

class ProbeTests(unittest.TestCase):
    def setUp(self):
        self.api = {'ready': True, 'sourceAgeSeconds': 1, 'checkpointBlueScore': 999, 'historySource': 'fresh-dev-observed', 'generation': 1}
        self.source = {'database': {'blueScore': 1000}, 'kaspadServers': [{'blueScore': 1000}]}
    def test_fresh_dataset_is_healthy(self):
        self.assertIn('gapScores=1', assess(self.api, self.source))
    def test_not_ready_stale_missing_or_lagging_fails(self):
        for change in ({'ready': False}, {'sourceAgeSeconds': 61}, {'sourceAgeSeconds': None}, {'checkpointBlueScore': None}, {'checkpointBlueScore': -3000}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                assess(self.api | change, self.source)
    def test_source_backlog_fails(self):
        with self.assertRaises(ValueError):
            assess(self.api, self.source | {'database': {'blueScore': -3000}})

if __name__ == '__main__': unittest.main()

class RetryTests(unittest.TestCase):
    def test_only_transient_503_is_retried_and_budget_is_finite(self):
        import health_probe
        import urllib.error
        from unittest.mock import patch
        for status, expected_calls in [(503,4),(403,1)]:
            error=urllib.error.HTTPError('https://example.invalid',status,'test',None,None)
            with self.subTest(status=status), patch.object(health_probe.urllib.request,'urlopen',side_effect=error) as fetch, patch.object(health_probe.time,'sleep') as sleep, patch('builtins.print'):
                self.assertEqual(health_probe.main(),1)
                self.assertEqual(fetch.call_count,expected_calls)
                self.assertEqual(sleep.call_count,expected_calls-1)
