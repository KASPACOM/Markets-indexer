import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from prepare import prepare
from rehearse import cleanup_resources, compare_outputs, rehearse
from test_prepare import bundle, A
import hashlib


class RehearsalTests(unittest.TestCase):
    def test_cleanup_continues_after_timeout(self):
        calls = []
        def fake(*args, **kwargs):
            calls.append(args)
            if len(calls) == 1:
                raise subprocess.TimeoutExpired(args, 30)
            return subprocess.CompletedProcess(args, 0, '', '')
        with patch('rehearse.command', side_effect=fake):
            result = cleanup_resources('test-api', 'test-pg', 'test-network')
        self.assertEqual(len(calls), 3)
        self.assertEqual([x['removed'] for x in result], [False, True, True])

    def test_comparison_does_not_claim_completeness(self):
        observation = {'outpoint': {'transactionId': A, 'index': 0},
                       'scriptPublicKey': {'script': 'aa'}, 'amount': '12'}
        replay = {'txid': A, 'vout': 0, 'script': 'aa', 'amount': '12'}
        result = compare_outputs([replay], [observation])
        self.assertEqual(result['matchedObservedOutputs'], 1)
        self.assertFalse(result['complete'])
        replay['amount'] = '13'
        self.assertEqual(len(compare_outputs([replay], [observation])['mismatches']), 1)
        self.assertEqual(len(compare_outputs([], [observation])['observedMissingFromReplay']), 1)

    def test_isolated_invocation_logs_and_cleanup(self):
        calls = []
        def fake(*args, **kwargs):
            calls.append(args)
            stdout, stderr = '', ''
            if args[1] == 'inspect': stdout = 'true'
            if args[1] == 'logs': stdout, stderr = 'normal logs', 'error logs'
            if 'bash' in args: stdout = 'HTTP/1.0 200 OK\n\n{}'
            if 'psql' in args: stdout = '[]'
            return subprocess.CompletedProcess(args, 0, stdout, stderr)
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            raw = json.dumps(bundle()).encode(); (root/'bundle.json').write_bytes(raw)
            prepare(root/'bundle.json', root/'prepared', hashlib.sha256(raw).hexdigest())
            with patch('rehearse.command', side_effect=fake):
                report = rehearse(root/'prepared', 'sha256:'+'1'*64, 'sha256:'+'2'*64, root/'result.json')
            self.assertTrue(report['cleanupSucceeded'])
            self.assertEqual(report['apiLogs'], {'stdout': 'normal logs', 'stderr': 'error logs'})
            self.assertFalse(report['liveImportAllowed'])
        self.assertIn(('docker', 'network', 'create', '--internal', report['network']), calls)
        runs = [c for c in calls if c[1] == 'run']
        self.assertEqual(len(runs), 2)
        for args in runs:
            self.assertNotIn('-p', args)
            self.assertNotIn('--publish', args)
            self.assertNotIn('host', args)
            self.assertIn('--memory', args)
        self.assertIn('DATABASE_URL=postgresql://rehearsal@db/rehearsal', runs[1])
        self.assertFalse(any('KASPA_' in arg or 'MONGO_' in arg for c in runs for arg in c))


if __name__ == '__main__':
    unittest.main()
