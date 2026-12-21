import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import chain_lag as lag


class ChainLag(unittest.TestCase):
    def source(self):
        return {'kaspadServers': [{'isSynced': True, 'blueScore': 200000}],
                'database': {'isSynced': True, 'blueScore': 199990, 'acceptedTxBlockTime': 20000000}}

    def checkpoints(self):
        return {'ingestion_score': 100000, 'ingestion_ms': 5600000,
                'serving_score': 99900, 'serving_ms': 5590000}

    def test_advancing_but_four_hours_behind(self):
        result = lag.observations(self.checkpoints(), self.source(), 20000)
        self.assertIn('markets_chain_lag_seconds{stage="ingestion"} 14400.0', result)
        self.assertIn('markets_chain_lag_seconds{stage="serving"} 14410.0', result)
        newer = self.checkpoints()
        newer['ingestion_ms'] += 1000
        self.assertIn('markets_chain_lag_seconds{stage="ingestion"} 14399.0', lag.observations(newer, self.source(), 20000))

    def test_recent_source_check_cannot_hide_serving_delay(self):
        c = self.checkpoints()
        c.update(ingestion_ms=19999000, ingestion_score=199989)
        result = lag.observations(c, self.source(), 20000)
        self.assertIn('markets_chain_lag_seconds{stage="ingestion"} 1.0', result)
        self.assertIn('markets_chain_lag_seconds{stage="serving"} 14410.0', result)

    def test_stale_and_unsynced_source_rejected(self):
        for mutation in ({'isSynced': False}, {'acceptedTxBlockTime': 19000000}, {'blueScore': 100000}):
            s = self.source(); s['database'].update(mutation)
            with self.assertRaises(ValueError): lag.observations(self.checkpoints(), s, 20000)

    def test_missing_and_future_checkpoints_rejected(self):
        for value in (None, float('nan'), 0, True, 21000000):
            c = self.checkpoints(); c['serving_ms'] = value
            with self.assertRaises(ValueError): lag.observations(c, self.source(), 20000)

    def test_interruption_during_collection_leaves_explicit_failure(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'metrics'
            path.write_text('markets_lag_probe_success 1\nmarkets_chain_lag_seconds 0\n')
            with patch('sys.argv', ['probe', '--metrics-file', str(path)]), patch.object(lag, 'collect', side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    lag.main()
            self.assertIn('markets_lag_probe_success 0', path.read_text())
            self.assertNotIn('markets_chain_lag_seconds', path.read_text())

    def test_success_replaces_initial_failure_with_complete_sample(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'metrics'
            def collect():
                self.assertIn('markets_lag_probe_success 0', path.read_text())
                return lag.observations(self.checkpoints(), self.source(), 20000)
            with patch('sys.argv', ['probe', '--metrics-file', str(path)]), patch.object(lag, 'collect', side_effect=collect):
                self.assertEqual(lag.main(), 0)
            self.assertIn('markets_lag_probe_success 1', path.read_text())
            self.assertIn('stage="ingestion"', path.read_text())
            self.assertIn('stage="serving"', path.read_text())

    def test_failure_replaces_previous_success_instead_of_reporting_zero_lag(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'metrics'
            path.write_text('markets_chain_lag_seconds 0\n')
            with patch('sys.argv', ['probe', '--metrics-file', str(path)]), patch.object(lag, 'collect', side_effect=ValueError('bad')):
                self.assertEqual(lag.main(), 1)
            self.assertIn('markets_lag_probe_success 0', path.read_text())
            self.assertNotIn('markets_chain_lag_seconds', path.read_text())
            self.assertEqual(list(Path(folder).iterdir()), [path])


if __name__ == '__main__': unittest.main()
