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
