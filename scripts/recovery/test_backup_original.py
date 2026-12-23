import importlib.util
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location('backup', Path(__file__).with_name('backup-original.py'))
backup = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(backup)


class BackupGateTests(unittest.TestCase):
    def frozen(self):
        return {u: {'LoadState': 'loaded', 'ActiveState': 'inactive', 'MainPID': '0'} for u in backup.FROZEN_UNITS}

    def test_running_handoff_blocks_backup(self):
        state = self.frozen()
        unit = 'markets-finish-capacity-handoff-v3-20261223.service'
        state[unit] = {'LoadState': 'loaded', 'ActiveState': 'active', 'MainPID': '123'}
        self.assertEqual(backup.freeze_blockers(state), [unit])

    def test_absent_status_is_not_a_freeze_receipt(self):
        self.assertEqual(set(backup.freeze_blockers({})), set(backup.FROZEN_UNITS))

    def test_active_retention_timer_blocks_backup(self):
        state = self.frozen()
        state['markets-undo-retention.timer']['ActiveState'] = 'active'
        self.assertEqual(backup.freeze_blockers(state), ['markets-undo-retention.timer'])

    def test_api_mutation_routes_must_be_frozen(self):
        state = self.frozen()
        state['markets-api.service']['ActiveState'] = 'active'
        self.assertEqual(backup.freeze_blockers(state), ['markets-api.service'])

    def test_frozen_services_pass(self):
        self.assertEqual(backup.freeze_blockers(self.frozen()), [])


if __name__ == '__main__':
    unittest.main()
