import importlib.util
from pathlib import Path
import unittest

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


if __name__ == '__main__': unittest.main()
