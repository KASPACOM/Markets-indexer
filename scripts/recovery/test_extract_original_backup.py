import hashlib
import gzip
import importlib.util
import io
import os
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('extract_original', Path(__file__).with_name('extract-original-backup.py'))
extractor = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(extractor)


def archive(entries=None):
    output = io.BytesIO()
    entries = entries if entries is not None else [('PG_VERSION', b'16\n'), ('backup_manifest', b'{}'), ('base/1/1', b'data')]
    with tarfile.open(fileobj=output, mode='w:gz') as tar:
        for name, value in entries:
            member = tarfile.TarInfo(name)
            if isinstance(value, bytes):
                member.size = len(value)
                tar.addfile(member, io.BytesIO(value))
            else:
                member.type = value[0]
                member.linkname = '../outside'
                tar.addfile(member)
    return output.getvalue()


class ExtractionTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(dir="/dev/shm" if Path("/dev/shm").is_dir() else None)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.destination = self.root / 'restore'

    def run_extract(self, data, **kwargs):
        return extractor.extract(io.BytesIO(data), self.destination,
                                 kwargs.pop('expected_bytes', len(data)),
                                 kwargs.pop('expected_sha256', hashlib.sha256(data).hexdigest()),
                                 reserve_bytes=0, **kwargs)

    def test_complete_checksum_preserves_bytes_and_does_not_claim_recovery(self):
        data = archive()
        old_umask = os.umask(0o022)
        try:
            receipt = self.run_extract(data)
        finally:
            os.umask(old_umask)
        self.assertTrue(receipt['fullStreamChecksumVerified'])
        self.assertFalse(receipt['restoreVerified'])
        self.assertFalse(receipt['pgVerifyBackupPassed'])
        self.assertFalse(receipt['databaseStarted'])
        self.assertEqual((self.destination / 'base/1/1').read_bytes(), b'data')
        self.assertEqual(self.destination.stat().st_mode & 0o777, 0o700)
        self.assertEqual((self.destination / 'base/1/1').stat().st_mode & 0o777, 0o600)

    def test_existing_directory_and_symlink_are_never_overwritten(self):
        self.destination.mkdir()
        with self.assertRaises(FileExistsError):
            self.run_extract(archive())
        self.destination.rmdir()
        self.destination.symlink_to(self.root, target_is_directory=True)
        with self.assertRaises(FileExistsError):
            self.run_extract(archive())

    def test_traversal_absolute_and_tablespace_paths_are_rejected(self):
        for path in ['../outside', '/outside', 'base/../../outside', 'base\\outside', 'pg_tblspc/42/file']:
            with self.subTest(path=path):
                self.destination = self.root / str(len(list(self.root.iterdir())))
                with self.assertRaisesRegex(ValueError, 'path|tablespace'):
                    self.run_extract(archive([(path, b'evil')]))
        self.assertFalse((self.root / 'outside').exists())

    def test_links_and_special_files_are_rejected(self):
        for kind in [tarfile.SYMTYPE, tarfile.LNKTYPE, tarfile.FIFOTYPE, tarfile.CHRTYPE, tarfile.BLKTYPE]:
            with self.subTest(kind=kind):
                self.destination = self.root / str(len(list(self.root.iterdir())))
                with self.assertRaisesRegex(ValueError, 'links and special'):
                    self.run_extract(archive([('unsafe', (kind,))]))

    def test_extensions_are_rejected_before_declared_payload_is_read(self):
        for kind in [tarfile.XHDTYPE, tarfile.XGLTYPE, tarfile.GNUTYPE_LONGNAME,
                     tarfile.GNUTYPE_LONGLINK, tarfile.GNUTYPE_SPARSE]:
            with self.subTest(kind=kind):
                self.destination = self.root / str(len(list(self.root.iterdir())))
                member = tarfile.TarInfo('metadata')
                member.type = kind
                member.size = 100 * 1024**3
                # Deliberately omit the huge payload. Rejection must occur at
                # its header, before tarfile attempts to read/materialize it.
                data = gzip.compress(member.tobuf(format=tarfile.GNU_FORMAT) + b'\0' * 1024)
                with self.assertRaisesRegex(ValueError, 'extensions'):
                    self.run_extract(data)

    def test_explicit_and_implicit_directories_observe_reserve(self):
        for entries, free in [([('dir', (tarfile.DIRTYPE,))], [10 * extractor.CHUNK, 0]),
                              ([('dir/file', b'x')], [10 * extractor.CHUNK, 10 * extractor.CHUNK, 0])]:
            self.destination = self.root / str(len(list(self.root.iterdir())))
            with patch.object(extractor, 'available_bytes', side_effect=free):
                with self.assertRaisesRegex(ValueError, 'reserved free space'):
                    self.run_extract(archive(entries))
            self.assertFalse((self.destination / 'dir').exists())

    def test_final_capacity_check_withholds_receipt(self):
        finished = False
        original_finish = extractor.CheckedStream.finish
        def finish(stream, checksum):
            nonlocal finished
            original_finish(stream, checksum)
            finished = True
        with patch.object(extractor.CheckedStream, 'finish', finish), \
             patch.object(extractor, 'available_bytes', side_effect=lambda path: 0 if finished else 10 * extractor.CHUNK):
            with self.assertRaisesRegex(ValueError, 'reserved free space'):
                self.run_extract(archive())

    def test_duplicate_paths_cannot_replace_extracted_files(self):
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            self.run_extract(archive([('PG_VERSION', b'16\n'), ('./PG_VERSION', b'bad')]))
        self.assertEqual((self.destination / 'PG_VERSION').read_bytes(), b'16\n')

    def test_wrong_checksum_preserves_partial_directory_without_success(self):
        with self.assertRaisesRegex(ValueError, 'checksum'):
            self.run_extract(archive(), expected_sha256='0' * 64)
        self.assertTrue((self.destination / 'backup_manifest').exists())

    def test_recorded_size_must_match_complete_input(self):
        data = archive()
        for delta in [-1, 1]:
            with self.subTest(delta=delta):
                self.destination = self.root / str(delta)
                with self.assertRaisesRegex(ValueError, 'size'):
                    self.run_extract(data, expected_bytes=len(data) + delta)

    def test_expanded_size_and_member_count_are_bounded(self):
        with self.assertRaisesRegex(ValueError, 'capacity budget'):
            self.run_extract(archive(), max_bytes=1)
        self.destination = self.root / 'members'
        with patch.object(extractor, 'MAX_MEMBERS', 1):
            with self.assertRaisesRegex(ValueError, 'member limit'):
                self.run_extract(archive())

    def test_reserved_space_is_not_consumed(self):
        with patch.object(extractor, 'available_bytes', return_value=0):
            with self.assertRaisesRegex(ValueError, 'reserved free space'):
                self.run_extract(archive())
        self.assertFalse((self.destination / 'PG_VERSION').exists())

    def test_version_and_manifest_are_required(self):
        for entries in [[('PG_VERSION', b'15\n')], [('PG_VERSION', b'16\n')], [('PG_VERSION', b'1' * 65)]]:
            self.destination = self.root / str(len(list(self.root.iterdir())))
            with self.assertRaisesRegex(ValueError, 'PostgreSQL|manifest'):
                self.run_extract(archive(entries))

    def test_truncated_archive_never_returns_receipt(self):
        data = archive()[:30]
        with self.assertRaises((tarfile.TarError, EOFError)):
            self.run_extract(data)


if __name__ == '__main__':
    unittest.main()
