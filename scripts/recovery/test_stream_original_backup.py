import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('stream_backup', Path(__file__).with_name('stream-original-backup.py'))
stream = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(stream)


class StreamTests(unittest.TestCase):
    def run_transfer(self, payload=b'archive bytes across several parts', exit_code=0,
                     fail=None, head_size=None, maximum=1000):
        self.calls, self.uploaded = [], []
        def api(args, pass_fds=()):
            self.calls.append(args)
            self.assertIn('--expected-bucket-owner', args)
            if args[0] == fail:
                raise RuntimeError('injected ' + fail)
            if args[0] == 'create-multipart-upload':
                self.assertEqual(args[-2:], ['--server-side-encryption', 'AES256'])
                return {'UploadId': 'our-new-upload'}
            if args[0] == 'upload-part':
                descriptor = pass_fds[0]
                with open(args[args.index('--body') + 1], 'rb') as body:
                    self.uploaded.append(body.read())
                self.assertLessEqual(os.fstat(descriptor).st_size, 8)
                return {'ETag': str(len(self.uploaded))}
            if args[0] == 'complete-multipart-upload':
                self.assertEqual(args[-2:], ['--if-none-match', '*'])
                manifest = json.loads(Path(args[args.index('--multipart-upload') + 1][7:]).read_text())
                self.assertEqual([x['PartNumber'] for x in manifest['Parts']], list(range(1, len(self.uploaded) + 1)))
                return {'ETag': 'completed', 'VersionId': 'version-one'}
            if args[0] == 'head-object':
                self.assertEqual(args[-2:], ['--version-id', 'version-one'])
                return {'ContentLength': len(payload) if head_size is None else head_size, 'ServerSideEncryption': 'AES256'}
            if args[0] == 'abort-multipart-upload':
                self.assertEqual(args[-2:], ['--upload-id', 'our-new-upload'])
                return {}
            self.fail('unexpected API operation')
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryFile() as output:
            self.directory = Path(directory)
            output.write(payload); output.seek(0)
            source = SimpleNamespace(stdout=output, wait=lambda **kw: exit_code)
            try:
                return stream.transfer(lambda: source, stream.PREFIX + 'fixture.tar.gz', self.directory,
                                       api=api, part_bytes=8, max_bytes=maximum)
            finally:
                self.receipts = {path.name: json.loads(path.read_text()) for path in self.directory.iterdir()}

    def test_bounded_memory_parts_preserve_exact_bytes_and_hash(self):
        payload = b'archive bytes across several parts'
        receipt = self.run_transfer(payload)
        self.assertEqual(b''.join(self.uploaded), payload)
        self.assertEqual(receipt['sha256'], hashlib.sha256(payload).hexdigest())
        self.assertEqual(receipt['bytes'], len(payload))
        self.assertFalse(receipt['fullReadbackVerified'])
        self.assertFalse(receipt['restoreVerified'])
        self.assertTrue(self.receipts['head-verified.json']['sizeAndEncryptionVerified'])

    def test_remote_freeze_failure_never_completes_object(self):
        with self.assertRaisesRegex(RuntimeError, 'freeze audit failed'):
            self.run_transfer(exit_code=2)
        self.assertNotIn('complete-multipart-upload', [x[0] for x in self.calls])
        self.assertEqual(self.calls[-1][0], 'abort-multipart-upload')
        self.assertNotIn('transfer.json', self.receipts)

    def test_upload_and_conditional_completion_failures_abort_only_own_upload(self):
        for operation in ['upload-part', 'complete-multipart-upload']:
            with self.subTest(operation=operation), self.assertRaisesRegex(RuntimeError, 'injected'):
                self.run_transfer(fail=operation)
            self.assertEqual(self.calls[-1][0], 'abort-multipart-upload')
            self.assertNotIn('delete-object', [x[0] for x in self.calls])
            self.assertNotIn('transfer.json', self.receipts)

    def test_empty_or_over_budget_stream_cannot_publish(self):
        for payload, maximum in [(b'', 100), (b'0123456789', 8)]:
            with self.subTest(payload=payload), self.assertRaises(RuntimeError):
                self.run_transfer(payload, maximum=maximum)
            self.assertNotIn('complete-multipart-upload', [x[0] for x in self.calls])
            self.assertEqual(self.calls[-1][0], 'abort-multipart-upload')

    def test_completed_object_is_preserved_when_metadata_check_fails(self):
        with self.assertRaisesRegex(RuntimeError, 'metadata mismatch'):
            self.run_transfer(head_size=1)
        self.assertIn('transfer.json', self.receipts)
        self.assertNotIn('head-verified.json', self.receipts)
        self.assertNotIn('abort-multipart-upload', [x[0] for x in self.calls])
        self.assertNotIn('delete-object', [x[0] for x in self.calls])

    def test_journal_failure_after_creation_aborts_upload(self):
        calls = []
        def api(args, **kw):
            calls.append(args[0]); return {'UploadId': 'our-upload'}
        with patch.object(stream, 'private_json', side_effect=OSError('disk full')):
            with self.assertRaisesRegex(OSError, 'disk full'):
                stream.transfer(SimpleNamespace(), stream.PREFIX + 'fixture.tar.gz', Path('/unused'), api=api)
        self.assertEqual(calls, ['create-multipart-upload', 'abort-multipart-upload'])

    def test_preview_does_not_start_source_or_aws(self):
        with patch('sys.argv', ['stream', '--source-script', '/reviewed/backup.py',
                               '--key', stream.PREFIX + 'fixture.tar.gz', '--journal', '/unused']), \
                patch.object(stream.subprocess, 'Popen') as source, \
                patch.object(stream.subprocess, 'check_output') as aws, \
                patch('sys.stdout', new_callable=io.StringIO) as output:
            self.assertEqual(stream.main(), 0)
        source.assert_not_called(); aws.assert_not_called()
        self.assertFalse(json.loads(output.getvalue())['applied'])

    def test_connected_but_stalled_source_aborts_its_upload(self):
        read_fd, write_fd = os.pipe()
        calls = []
        original_read = stream.read_part
        def api(args, **kw):
            calls.append(args[0]); return {'UploadId': 'our-upload'}
        try:
            with os.fdopen(read_fd, 'rb') as reader, tempfile.TemporaryDirectory() as directory, \
                    patch.object(stream, 'read_part', side_effect=lambda r, n, deadline:
                                 original_read(r, n, deadline, idle_timeout=0.02)):
                source = SimpleNamespace(stdout=reader, wait=lambda **kw: self.fail('stalled source cannot exit'))
                with self.assertRaisesRegex(TimeoutError, 'read deadline'):
                    stream.transfer(lambda: source, stream.PREFIX + 'fixture.tar.gz', Path(directory), api=api)
            self.assertEqual(calls, ['create-multipart-upload', 'abort-multipart-upload'])
        finally:
            os.close(write_fd)

    def test_overall_deadline_cannot_be_extended_by_source_bytes(self):
        with tempfile.TemporaryFile() as reader:
            reader.write(b'bytes'); reader.seek(0)
            with self.assertRaisesRegex(TimeoutError, 'read deadline'):
                stream.read_part(reader, 8, deadline=stream.time.monotonic() - 1)


if __name__ == '__main__':
    unittest.main()
