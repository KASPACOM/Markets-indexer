#!/usr/bin/env python3
"""Extract a checksummed original-cluster stream into new isolated scratch space.

This never starts PostgreSQL, changes ownership, or deletes partial output.
pg_verifybackup and isolated recovery must pass separately before restoration
is considered verified. The caller must pin the S3 object version or ETag.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import sys
import tarfile

CHUNK = 1024 * 1024
MAX_BYTES = 1024**4
RESERVE_BYTES = 200 * 1024**3
MAX_MEMBERS = 200_000


class PlainBackupMember(tarfile.TarInfo):
    def _proc_member(self, archive):
        # Reject extensions at the dispatch point before tarfile reads their
        # payloads. Recent Python releases bypass public frombuf overrides.
        # Regression fixtures exercise this hook against the hosted runtime.
        if self.type not in (tarfile.REGTYPE, tarfile.AREGTYPE, tarfile.DIRTYPE):
            raise ValueError('archive extensions, links and special files are forbidden')
        return super()._proc_member(archive)


class CheckedStream:
    def __init__(self, source, expected_bytes):
        self.source = source
        self.expected_bytes = expected_bytes
        self.count = 0
        self.digest = hashlib.sha256()

    def read(self, size):
        block = self.source.read(min(size, CHUNK))
        self.count += len(block)
        if self.count > self.expected_bytes:
            raise ValueError('compressed stream exceeds recorded size')
        self.digest.update(block)
        return block

    def finish(self, expected_sha256):
        while self.read(CHUNK):
            pass
        if self.count != self.expected_bytes:
            raise ValueError('compressed stream size differs from receipt')
        if self.digest.hexdigest() != expected_sha256:
            raise ValueError('compressed stream checksum differs from receipt')


def available_bytes(path):
    info = os.statvfs(path)
    return info.f_bavail * info.f_frsize


def checked_path(name):
    path = PurePosixPath(name)
    if len(name.encode('utf-8')) > 4096 or len(path.parts) > 128:
        raise ValueError('archive path exceeds bounded depth or length')
    if path.is_absolute() or '..' in path.parts or '\\' in name:
        raise ValueError('unsafe archive path')
    if not path.parts:
        raise ValueError('empty archive path')
    if path.parts[0] == 'pg_tblspc' and len(path.parts) > 1:
        raise ValueError('extra tablespaces require a separate restore procedure')
    return path


def require_space(path, reserve_bytes, extra=0):
    # Include metadata/allocation headroom rather than counting file bytes only.
    if available_bytes(path) < reserve_bytes + extra + CHUNK:
        raise ValueError('extraction would consume reserved free space')


def make_directories(root, relative, reserve_bytes):
    current = root
    for part in relative.parts:
        current = current / part
        if current.exists():
            if current.is_symlink() or not current.is_dir():
                raise ValueError('archive parent is not an ordinary directory')
            continue
        require_space(root, reserve_bytes)
        current.mkdir(mode=0o700)
        require_space(root, reserve_bytes)


def extract(source, destination, expected_bytes, expected_sha256,
            max_bytes=MAX_BYTES, reserve_bytes=RESERVE_BYTES):
    if not isinstance(expected_bytes, int) or not 0 < expected_bytes <= MAX_BYTES:
        raise ValueError('recorded compressed size must be within 1 TiB')
    if not re.fullmatch('[0-9a-f]{64}', expected_sha256):
        raise ValueError('recorded SHA256 must be lowercase hex')
    if not 0 < max_bytes <= MAX_BYTES or reserve_bytes < 0:
        raise ValueError('invalid extraction capacity limits')
    destination = Path(destination)
    # Refuse every pre-existing path, including an empty directory or symlink.
    require_space(destination.parent, reserve_bytes)
    destination.mkdir(mode=0o700)
    stream = CheckedStream(source, expected_bytes)
    seen = set()
    expanded = 0
    with tarfile.open(fileobj=stream, mode='r|gz', tarinfo=PlainBackupMember) as archive:
        for member in archive:
            if len(seen) >= MAX_MEMBERS:
                raise ValueError('archive member limit exceeded')
            relative = checked_path(member.name)
            if relative in seen:
                raise ValueError('duplicate archive path')
            seen.add(relative)
            if not (member.isdir() or member.isreg()):
                raise ValueError('archive links and special files are forbidden')
            target = destination.joinpath(*relative.parts)
            if member.isdir():
                make_directories(destination, relative, reserve_bytes)
                continue
            expanded += member.size
            if member.size < 0 or expanded > max_bytes:
                raise ValueError('expanded archive exceeds capacity budget')
            require_space(destination, reserve_bytes, member.size)
            make_directories(destination, relative.parent, reserve_bytes)
            contents = archive.extractfile(member)
            fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, 'wb') as output:
                remaining = member.size
                while remaining:
                    block = contents.read(min(CHUNK, remaining))
                    if not block:
                        raise ValueError('archive member ended before its recorded size')
                    require_space(destination, reserve_bytes, len(block))
                    output.write(block)
                    remaining -= len(block)
                output.flush()
                os.fsync(output.fileno())
    stream.finish(expected_sha256)
    require_space(destination, reserve_bytes)
    version = destination / 'PG_VERSION'
    if version.stat().st_size > 64 or version.read_text().strip() != '16':
        raise ValueError('original restore requires PostgreSQL 16')
    if not (destination / 'backup_manifest').is_file():
        raise ValueError('PostgreSQL backup manifest is missing')
    return {'format': 'kaspacom-original-extraction/1',
            'compressedBytes': stream.count, 'compressedSha256': stream.digest.hexdigest(),
            'expandedBytes': expanded, 'members': len(seen),
            'fullStreamChecksumVerified': True, 'pgVerifyBackupPassed': False,
            'databaseStarted': False, 'restoreVerified': False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--destination', required=True)
    parser.add_argument('--expected-bytes', required=True, type=int)
    parser.add_argument('--expected-sha256', required=True)
    parser.add_argument('--max-expanded-bytes', type=int, default=MAX_BYTES)
    args = parser.parse_args()
    os.umask(0o077)
    receipt = extract(sys.stdin.buffer, args.destination, args.expected_bytes,
                      args.expected_sha256, args.max_expanded_bytes)
    # Emit only after the full compressed stream and extracted markers pass.
    # Caller saves this separately from PGDATA; it is not recovery evidence.
    print(json.dumps(receipt, indent=2))


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'extraction failed; preserve partial scratch directory: {error}', file=sys.stderr)
        sys.exit(1)
