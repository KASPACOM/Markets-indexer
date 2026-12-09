import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location('guard', Path(__file__).resolve().parents[1] / 'hetzner/storage_guard.py')
guard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(guard)


class Storage(unittest.TestCase):
    def test_both_absolute_and_relative_headroom_are_required(self):
        gb = guard.GIB
        self.assertTrue(guard.decision(1700*gb, 500*gb))
        self.assertFalse(guard.decision(1700*gb, 300*gb))
        self.assertFalse(guard.decision(500*gb, 200*gb))
        self.assertTrue(guard.decision(1000*gb, 250*gb))

    def test_invalid_observation_or_limits_cannot_pass(self):
        for args in [(0, 0), (100, -1), (100, 101), (100, 50, 0), (100, 50, 1, 100)]:
            with self.assertRaises(ValueError):
                guard.decision(*args)

    def test_metrics_write_failure_cannot_bypass_stop(self):
        usage=SimpleNamespace(total=1000*guard.GIB,free=100*guard.GIB)
        with patch.object(guard.sys,'argv',['guard','--enforce','--metrics-file','/run/test.prom']), \
             patch.object(guard.Path,'is_dir',return_value=True), \
             patch.object(guard.shutil,'disk_usage',return_value=usage), \
             patch.object(guard.Path,'write_text',side_effect=OSError('read only')), \
             patch.object(guard.subprocess,'run') as stop:
            self.assertEqual(guard.main(),1)
            stop.assert_called_once_with(['systemctl','stop','markets-writer.service','markets-api.service'],check=True,timeout=60)


if __name__ == '__main__': unittest.main()
