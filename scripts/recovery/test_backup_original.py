import importlib.util
from pathlib import Path
import unittest
import json
import subprocess
import tempfile
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('backup', Path(__file__).with_name('backup-original.py'))
backup = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(backup)


class BackupGateTests(unittest.TestCase):
    def frozen(self):
        return {'units': {u: {'LoadState': 'loaded', 'ActiveState': 'inactive', 'MainPID': '0'} for u in backup.FROZEN_UNITS},
                'containers': {name: {'absent': True} for name in backup.PRODUCER_CONTAINERS}}

    def test_running_handoff_blocks_backup(self):
        state = self.frozen()
        unit = 'markets-finish-capacity-handoff-v3-20261223.service'
        state['units'][unit] = {'LoadState': 'loaded', 'ActiveState': 'active', 'MainPID': '123'}
        self.assertEqual(backup.freeze_blockers(state), [unit])

    def test_absent_status_is_not_a_freeze_receipt(self):
        self.assertEqual(set(backup.freeze_blockers({})), set(backup.FROZEN_UNITS) | {'container:' + name for name in backup.PRODUCER_CONTAINERS})

    def test_active_retention_timer_blocks_backup(self):
        state = self.frozen()
        state['units']['markets-undo-retention.timer']['ActiveState'] = 'active'
        self.assertEqual(backup.freeze_blockers(state), ['markets-undo-retention.timer'])

    def test_api_mutation_routes_must_be_frozen(self):
        state = self.frozen()
        state['units']['markets-api.service']['ActiveState'] = 'active'
        self.assertEqual(backup.freeze_blockers(state), ['markets-api.service'])

    def test_frozen_services_pass(self):
        self.assertEqual(backup.freeze_blockers(self.frozen()), [])


    def test_failed_unit_does_not_hide_running_container(self):
        for name in backup.PRODUCER_CONTAINERS:
            with self.subTest(container=name):
                state = self.frozen()
                state['units'][name + '.service']['ActiveState'] = 'failed'
                state['containers'][name] = {'Status': 'running', 'Running': True,
                    'Paused': False, 'Restarting': False, 'Pid': 12}
                self.assertEqual(backup.freeze_blockers(state), ['container:' + name])

    def test_unknown_and_incomplete_container_state_fail_closed(self):
        for value in ({}, {'Status': 'exited', 'Pid': 0}):
            state = self.frozen()
            state['containers']['markets-writer'] = value
            self.assertEqual(backup.freeze_blockers(state), ['container:markets-writer'])

    def test_stopped_container_passes_independent_check(self):
        state = self.frozen()
        state['containers']['markets-writer'] = {'Status': 'exited', 'Running': False,
            'Paused': False, 'Restarting': False, 'Pid': 0}
        self.assertEqual(backup.freeze_blockers(state), [])

    def test_container_restarted_during_backup_preserves_partial(self):
        after = self.frozen()
        after['containers']['markets-writer'] = {'Status': 'running', 'Running': True,
            'Paused': False, 'Restarting': False, 'Pid': 12}
        with tempfile.TemporaryDirectory() as root:
            target = Path(root)
            (target / 'provision.json').write_text('{}')
            with patch.object(backup, 'ROOT', target), patch('sys.argv', ['backup', '--apply']), \
                    patch.object(backup, 'inspect', side_effect=[self.frozen(), after]), \
                    patch.object(backup.shutil, 'disk_usage', return_value=type('Disk', (), {'free': 10**13})()), \
                    patch.object(backup.subprocess, 'check_output', return_value='1'), \
                    patch.object(backup.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0)):
                with self.assertRaisesRegex(RuntimeError, 'producer resumed'):
                    backup.main()
            self.assertTrue((target / 'original-cluster-backup/base.tar.gz.partial').exists())
            self.assertFalse((target / 'original-cluster-backup/backup.json').exists())

    def test_docker_query_failure_cannot_certify_freeze(self):
        result = subprocess.CompletedProcess([], 0,
            stdout='LoadState=loaded\nActiveState=inactive\nMainPID=0\n')
        with patch.object(backup.subprocess, 'run', return_value=result), \
                patch.object(backup.subprocess, 'check_output', side_effect=subprocess.CalledProcessError(1, 'docker')):
            with self.assertRaises(subprocess.CalledProcessError):
                backup.inspect()

if __name__ == '__main__':
    unittest.main()
