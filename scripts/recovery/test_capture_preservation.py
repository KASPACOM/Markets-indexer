import importlib.util
import contextlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('capture', Path(__file__).with_name('capture-preservation.py'))
capture = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(capture)


class CaptureTests(unittest.TestCase):
    def test_failed_process_preserves_partial_without_claiming_capture(self):
        with tempfile.TemporaryDirectory() as root:
            target = Path(root) / 'source.json'
            with self.assertRaises(RuntimeError):
                capture.capture([sys.executable, '-c', 'print("partial");raise SystemExit(1)'], target)
            self.assertFalse(target.exists())
            self.assertEqual(target.with_suffix('.json.partial').read_text(), 'partial\n')

    def test_size_budget_is_enforced_during_write(self):
        with tempfile.TemporaryDirectory() as root:
            target = Path(root) / 'source.json'
            with self.assertRaises(RuntimeError):
                capture.capture([sys.executable, '-c', 'import os;os.write(1,b"x"*10000);os.write(1,b"x")'], target, maximum=100)
            self.assertFalse(target.exists())
            self.assertLessEqual(target.with_suffix('.json.partial').stat().st_size, 100)

    def test_successful_capture_is_private_and_append_only(self):
        with tempfile.TemporaryDirectory() as root:
            target = Path(root) / 'source.json'
            capture.capture([sys.executable, '-c', 'print("{}")'], target)
            self.assertEqual(target.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(FileExistsError):
                capture.capture([sys.executable, '-c', 'print("{}")'], target)

    def test_unidentified_jsonl_cannot_be_sealed(self):
        with tempfile.TemporaryDirectory() as root:
            target = Path(root) / 'source.jsonl'
            target.write_text('{"kind":"output"}\n')
            with self.assertRaises(ValueError):
                capture.seal_jsonl(target)

    def test_runtime_capture_records_removed_frozen_containers(self):
        def fake_run(args, **kwargs):
            if args[:3] == ['docker', 'ps', '-a']:
                return 'markets-postgres\n'
            if args[:2] == ['docker', 'inspect']:
                return json.dumps([{'Name': '/markets-postgres', 'Image': 'sha256:example',
                    'Config': {'Image': 'postgres:16', 'Env': ['POSTGRES_PASSWORD=private-value']},
                    'State': {'Status': 'running'}, 'Mounts': [],
                    'HostConfig': {'NetworkMode': 'bridge', 'PortBindings': {}}}])
            return ''
        result = io.StringIO()
        with patch.object(subprocess, 'check_output', side_effect=fake_run), contextlib.redirect_stdout(result):
            exec(capture.RUNTIME, {})
        data = json.loads(result.getvalue())
        self.assertEqual([x['name'] for x in data['containers'] if x.get('absent')],
                         ['markets-api', 'markets-writer', 'markets-repair'])
        self.assertNotIn('private-value', result.getvalue())


if __name__ == '__main__':
    unittest.main()
