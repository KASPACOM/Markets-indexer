import importlib.util
from pathlib import Path
import unittest
import json
import subprocess
import tempfile
import copy
import io
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('backup', Path(__file__).with_name('backup-original.py'))
backup = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(backup)


class BackupGateTests(unittest.TestCase):
    def frozen(self):
        return {'units': {u: {'LoadState': 'loaded', 'ActiveState': 'inactive', 'MainPID': '0',
                **{field: '0' for field in backup.activation_fields(u)}} for u in backup.FROZEN_UNITS},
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
                    patch.object(backup, 'docker_epoch', return_value={'InvocationID': 'epoch'}), \
                    patch.object(backup, 'inspect', side_effect=[self.frozen(), after]), \
                    patch.object(backup.shutil, 'disk_usage', return_value=type('Disk', (), {'free': 10**13})()), \
                    patch.object(backup.subprocess, 'check_output', return_value='1'), \
                    patch.object(backup.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0)):
                with self.assertRaisesRegex(RuntimeError, 'producer resumed'):
                    backup.main()
            self.assertTrue((target / 'original-cluster-backup/base.tar.gz.partial').exists())
            self.assertFalse((target / 'original-cluster-backup/backup.json').exists())

    def audit(self, events=(), after=None, epochs=None):
        epoch = {'InvocationID': 'epoch', 'ExecMainStartTimestampMonotonic': '1'}
        with patch.object(backup, 'docker_epoch', side_effect=epochs or [epoch, epoch]), \
                patch.object(backup.time, 'time_ns', return_value=20_000_000_000), \
                patch.object(backup.time, 'monotonic_ns', return_value=110_000_000_000), \
                patch.object(backup, 'interval_events', return_value=(list(events), 20_000_000_000)):
            result = backup.audit_interval(self.frozen(), after or self.frozen(), epoch,
                                           10_000_000_000, 100_000_000_000, 15_000_000_000, 105_000_000_000)
            return result

    def test_event_subscription_establishes_before_deadline_without_filters(self):
        from unittest.mock import MagicMock
        response = io.BytesIO(b'{"Type":"container","Actor":{"Attributes":{"name":"other"}}}\n')
        response.status = 200
        connection = MagicMock()
        connection.getresponse.return_value = response
        with patch.object(backup, 'DockerConnection', return_value=connection), \
                patch.object(backup.time, 'time_ns', side_effect=[10_000_000_000, 11_000_000_000, 12_000_000_000, 15_000_000_001]):
            events, until = backup.interval_events(5_000_000_000)
        self.assertEqual(len(events), 1)
        self.assertEqual(until, 15_000_000_000)
        self.assertEqual(connection.request.call_args.args, ('GET', '/events?since=4&until=15.000000000'))
        connection.close.assert_called_once()

    def test_event_subscription_rejects_late_registration_and_early_eof(self):
        from unittest.mock import MagicMock
        for clock in ([10_000_000_000, 16_000_000_000], [10_000_000_000, 11_000_000_000, 12_000_000_000]):
            with self.subTest(clock=clock):
                response = io.BytesIO(b'')
                response.status = 200
                connection = MagicMock()
                connection.getresponse.return_value = response
                with patch.object(backup, 'DockerConnection', return_value=connection), \
                        patch.object(backup.time, 'time_ns', side_effect=clock):
                    with self.assertRaisesRegex(RuntimeError, 'deadline'):
                        backup.interval_events(5_000_000_000)
                connection.close.assert_called_once()

    def test_headers_alone_do_not_prove_subscription_was_registered(self):
        from unittest.mock import MagicMock
        for body, clock in [(b'{}\n', [10_000_000_000, 11_000_000_000, 16_000_000_000]),
                            (b'', [10_000_000_000, 11_000_000_000])]:
            response = io.BytesIO(body)
            response.status = 200
            connection = MagicMock()
            connection.getresponse.return_value = response
            with patch.object(backup, 'DockerConnection', return_value=connection), \
                    patch.object(backup.time, 'time_ns', side_effect=clock):
                with self.assertRaisesRegex(RuntimeError, 'deadline'):
                    backup.interval_events(5_000_000_000)

    def test_event_subscription_rejects_truncated_record_and_history_limit(self):
        from unittest.mock import MagicMock
        for body, reason in [(b'{}', 'invalid'), (b'{}\n' * 256, 'retention limit')]:
            response = io.BytesIO(body)
            response.status = 200
            connection = MagicMock()
            connection.getresponse.return_value = response
            with patch.object(backup, 'DockerConnection', return_value=connection), \
                    patch.object(backup.time, 'time_ns', side_effect=[10_000_000_000, 11_000_000_000, 12_000_000_000]):
                with self.assertRaisesRegex(RuntimeError, reason):
                    backup.interval_events(5_000_000_000)

    def test_receipt_certifies_capture_not_later_observation_tail(self):
        receipt = self.audit()
        self.assertEqual(receipt['sinceNs'], 10_000_000_000)
        self.assertEqual(receipt['untilNs'], 15_000_000_000)
        self.assertEqual(receipt['eventObservationUntilNs'], 20_000_000_000)

    def test_removed_producer_cannot_hide_brief_activation(self):
        for action in ('create', 'start', 'die', 'destroy'):
            with self.subTest(action=action), self.assertRaisesRegex(RuntimeError, 'lifecycle activity'):
                self.audit([{'Type': 'container', 'Action': action,
                    'Actor': {'Attributes': {'name': 'markets-writer'}}}])

    def test_stopped_service_activation_timestamps_invalidate_freeze(self):
        for unit in backup.FROZEN_UNITS:
            with self.subTest(unit=unit):
                after = copy.deepcopy(self.frozen())
                after['units'][unit]['ActiveEnterTimestampMonotonic'] = '999'
                with self.assertRaisesRegex(RuntimeError, 'producer activation'):
                    self.audit(after=after)

    def test_missing_activation_evidence_is_not_a_freeze(self):
        after = self.frozen()
        del after['units']['markets-writer.service']['InvocationID']
        with self.assertRaisesRegex(RuntimeError, 'producer activation'):
            self.audit(after=after)

    def test_event_history_at_limit_cannot_hide_evicted_producer(self):
        unrelated = {'Type': 'container', 'Actor': {'Attributes': {'name': 'other'}}}
        with self.assertRaisesRegex(RuntimeError, 'retention limit'):
            self.audit([unrelated] * 256)
        self.assertEqual(self.audit([unrelated] * 255)['eventCount'], 255)

    def test_daemon_restart_invalidates_history_before_or_after_query(self):
        original = {'InvocationID': 'epoch', 'ExecMainStartTimestampMonotonic': '1'}
        changed = {'InvocationID': 'new', 'ExecMainStartTimestampMonotonic': '2'}
        for epochs in ([changed], [original, changed]):
            with self.subTest(epochs=epochs), self.assertRaisesRegex(RuntimeError, 'Docker restarted'):
                self.audit(epochs=epochs)

    def test_clock_discontinuity_cannot_certify_freeze(self):
        with patch.object(backup.time, 'time_ns', return_value=5), \
                patch.object(backup.time, 'monotonic_ns', return_value=100):
            with self.assertRaisesRegex(RuntimeError, 'clock discontinuity'):
                backup.audit_interval(self.frozen(), self.frozen(), {}, 10, 90, 5, 100)

    def test_lifecycle_rejection_retains_partial_without_receipt(self):
        with tempfile.TemporaryDirectory() as root:
            target = Path(root)
            (target / 'provision.json').write_text('{}')
            with patch.object(backup, 'ROOT', target), patch('sys.argv', ['backup', '--apply']), \
                    patch.object(backup, 'docker_epoch', return_value={}), \
                    patch.object(backup, 'inspect', side_effect=[self.frozen(), self.frozen()]), \
                    patch.object(backup, 'audit_interval', side_effect=RuntimeError('producer lifecycle activity')), \
                    patch.object(backup.shutil, 'disk_usage', return_value=type('Disk', (), {'free': 10**13})()), \
                    patch.object(backup.subprocess, 'check_output', return_value='1'), \
                    patch.object(backup.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0)):
                with self.assertRaisesRegex(RuntimeError, 'lifecycle activity'):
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

    def test_cli_inspection_is_pinned_to_audited_socket(self):
        import os
        with patch.dict(os.environ, {'DOCKER_HOST': 'tcp://other-host:2375', 'DOCKER_CONTEXT': 'other'}), \
                patch.object(backup, 'unit_state', return_value={}), \
                patch.object(backup.subprocess, 'check_output', return_value='') as command:
            backup.inspect()
        self.assertEqual(command.call_args.args[0][:3], ['docker', '--host', 'unix:///var/run/docker.sock'])

    def test_stream_source_keeps_json_off_archive_and_does_not_claim_a_checksum(self):
        from unittest.mock import MagicMock
        output = MagicMock()
        output.buffer = io.BytesIO()
        phases = []
        def observe():
            phases.append('inspect')
            return self.frozen()
        def capture(*args, **kwargs):
            phases.append('capture')
            return subprocess.CompletedProcess([], 0)
        def wall_clock():
            phases.append('clock')
            return 100 if phases.count('clock') == 1 else 200
        with tempfile.TemporaryDirectory() as root:
            target = Path(root)
            (target / 'provision.json').write_text('{}')
            with patch.object(backup, 'ROOT', target), patch('sys.argv', ['backup', '--apply', '--stream-stdout']), \
                    patch.object(backup, 'docker_epoch', return_value={}), \
                    patch.object(backup, 'inspect', side_effect=observe), \
                    patch.object(backup, 'audit_interval', return_value={'eventCount': 3}) as audit, \
                    patch.object(backup.time, 'time_ns', side_effect=wall_clock), \
                    patch.object(backup.time, 'monotonic_ns', side_effect=[1000, 1100]), \
                    patch.object(backup.shutil, 'disk_usage', return_value=type('Disk', (), {'free': 300 * 1024**3})()), \
                    patch.object(backup.subprocess, 'check_output', return_value=str(600 * 1024**3)), \
                    patch.object(backup.subprocess, 'run', side_effect=capture) as command, \
                    patch.object(backup.sys, 'stdout', output), patch.object(backup.sys, 'stderr', io.StringIO()):
                self.assertEqual(backup.main(), 0)
            self.assertEqual(phases, ['inspect', 'clock', 'capture', 'clock', 'inspect'])
            self.assertEqual(audit.call_args.args[3:], (100, 1000, 200, 1100))
            output.write.assert_not_called()
            self.assertIs(command.call_args.kwargs['stdout'], output.buffer)
            self.assertIn('--compress=gzip:1', command.call_args.args[0])
            directory = target / 'original-cluster-backup'
            self.assertFalse((directory / 'base.tar.gz').exists())
            self.assertFalse((directory / 'base.tar.gz.partial').exists())
            receipt = json.loads((directory / 'backup.json').read_text())
            self.assertEqual(receipt['transport'], 'stdout')
            self.assertNotIn('sha256', receipt)
            self.assertTrue(receipt['archiveChecksumPendingAtReceiver'])
            self.assertFalse(receipt['offMachineCopyVerified'])
            self.assertFalse(receipt['restoreVerified'])

if __name__ == '__main__':
    unittest.main()
