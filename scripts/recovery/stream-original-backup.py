#!/usr/bin/env python3
"""Stream a frozen original backup into an append-only, encrypted S3 object.

No services are stopped here. The remote reviewed backup script enforces the
freeze and exits successfully only after its interval audit. Upload completion
requires that exit status. A transfer receipt is not a restore verification.
Linux memfd buffers avoid staging the full archive on either host's disk.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import select
import subprocess
import time

BUCKET = 'kaspacom-tn10-rest-history-archive-009160070963'
OWNER = '009160070963'
PREFIX = 'dev-reset/combined-20261224/'
PART_BYTES = 128 * 1024**2
MAX_BYTES = 1024**4
STREAM_SECONDS = 4 * 60 * 60
IDLE_SECONDS = 15 * 60


def aws(arguments, pass_fds=()):
    environment = dict(os.environ, AWS_MAX_ATTEMPTS='3', AWS_RETRY_MODE='standard')
    result = subprocess.run(['aws', '--region', 'eu-central-1', 's3api'] + arguments,
                            capture_output=True, text=True, check=True, timeout=600,
                            env=environment, pass_fds=pass_fds)
    return json.loads(result.stdout) if result.stdout.strip() else {}


def private_json(path, value):
    with path.open('x') as out:
        os.chmod(path, 0o600)
        json.dump(value, out, indent=2)
        out.write('\n'); out.flush(); os.fsync(out.fileno())


def read_part(reader, size, deadline, idle_timeout=IDLE_SECONDS):
    result = bytearray()
    idle_deadline = time.monotonic() + idle_timeout
    while len(result) < size:
        remaining = min(deadline, idle_deadline) - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('backup stream exceeded its idle or overall read deadline')
        ready, _, _ = select.select([reader.fileno()], [], [], min(remaining, 30))
        if not ready:
            continue
        block = os.read(reader.fileno(), min(size - len(result), 1024 * 1024))
        if not block:
            break
        result.extend(block)
        idle_deadline = time.monotonic() + idle_timeout
    return result


def transfer(start_source, key, journal, api=aws, part_bytes=PART_BYTES, max_bytes=MAX_BYTES):
    base = ['--bucket', BUCKET, '--key', key, '--expected-bucket-owner', OWNER]
    upload = api(['create-multipart-upload'] + base + ['--server-side-encryption', 'AES256'])['UploadId']
    completed = False
    digest, total, parts = hashlib.sha256(), 0, []
    try:
        private_json(journal / 'multipart.json', {'bucket': BUCKET, 'key': key, 'uploadId': upload})
        source = start_source()
        deadline = time.monotonic() + STREAM_SECONDS
        while True:
            block = read_part(source.stdout, part_bytes, deadline)
            if not block:
                break
            total += len(block)
            if total > max_bytes or len(parts) >= 10000:
                raise RuntimeError('backup exceeds the bounded upload budget')
            digest.update(block)
            descriptor = os.memfd_create('original-backup-part', os.MFD_CLOEXEC)
            try:
                with os.fdopen(descriptor, 'wb', closefd=False) as buffer:
                    buffer.write(block); buffer.flush()
                os.lseek(descriptor, 0, os.SEEK_SET)
                result = api(['upload-part'] + base + ['--upload-id', upload,
                    '--part-number', str(len(parts) + 1), '--body', f'/proc/self/fd/{descriptor}'],
                    pass_fds=(descriptor,))
            finally:
                os.close(descriptor)
            parts.append({'PartNumber': len(parts) + 1, 'ETag': result['ETag']})
        if source.wait(timeout=300) != 0:
            raise RuntimeError('remote backup or freeze audit failed; object completion refused')
        if not total:
            raise RuntimeError('empty backup stream; object completion refused')
        private_json(journal / 'parts.json', {'Parts': parts})
        result = api(['complete-multipart-upload'] + base + ['--upload-id', upload,
            '--multipart-upload', 'file://' + str((journal / 'parts.json').resolve()),
            '--if-none-match', '*'])
        completed = True
        receipt = {'format': 'tn10-original-backup-transfer/1', 'bucket': BUCKET, 'key': key,
            'bytes': total, 'sha256': digest.hexdigest(), 'parts': len(parts),
            'etag': result.get('ETag'), 'versionId': result.get('VersionId'),
            'sourceExitCode': 0, 'fullReadbackVerified': False, 'restoreVerified': False}
        private_json(journal / 'transfer.json', receipt)
        head = api(['head-object'] + base + (['--version-id', result['VersionId']] if result.get('VersionId') else []))
        if head.get('ContentLength') != total or head.get('ServerSideEncryption') != 'AES256':
            raise RuntimeError('completed archive metadata mismatch; preserve object for investigation')
        private_json(journal / 'head-verified.json', receipt | {'sizeAndEncryptionVerified': True})
        return receipt
    except BaseException:
        if not completed:
            # Only this new multipart upload is aborted. Existing objects are
            # never deleted, including after an uncertain completion response.
            try:
                api(['abort-multipart-upload'] + base + ['--upload-id', upload])
            except Exception:
                private_json(journal / 'abort-unconfirmed.json', {'uploadId': upload, 'key': key})
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--source-script', required=True)
    parser.add_argument('--key', required=True)
    parser.add_argument('--journal', type=Path, required=True)
    args = parser.parse_args()
    if not args.key.startswith(PREFIX) or not args.key.endswith('.tar.gz') or '..' in args.key.split('/'):
        parser.error('key must be a new .tar.gz object under the combined reset prefix')
    if not args.source_script.startswith('/') or '\n' in args.source_script:
        parser.error('source script must be an absolute reviewed path on Hetzner')
    command = ['ssh', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
               '-o', 'ConnectTimeout=10', '-o', 'ServerAliveInterval=30',
               '-o', 'ServerAliveCountMax=3', 'markets-hetzner',
               shlex.join(['python3', args.source_script, '--apply', '--stream-stdout'])]
    if not args.apply:
        print(json.dumps({'applied': False, 'bucket': BUCKET, 'key': args.key,
            'sourceCommand': command, 'partBytes': PART_BYTES, 'maximumBytes': MAX_BYTES,
            'requiresFrozenProducers': True, 'restoreVerified': False}, indent=2))
        return 0
    # Refuse an older CLI before launching a multi-hour source backup.
    skeleton = subprocess.check_output(['aws', 's3api', 'complete-multipart-upload',
                                        '--generate-cli-skeleton', 'input'], text=True, timeout=10)
    if 'IfNoneMatch' not in json.loads(skeleton):
        raise RuntimeError('AWS CLI lacks append-only multipart completion support')
    os.umask(0o077)
    args.journal.mkdir(mode=0o700, parents=False, exist_ok=False)
    with (args.journal / 'source.stderr').open('xb') as errors:
        source = None
        def start_source():
            nonlocal source
            source = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=errors)
            return source
        try:
            receipt = transfer(start_source, args.key, args.journal)
        finally:
            if source is not None:
                source.stdout.close()
            if source is not None and source.poll() is None:
                source.terminate()
                try:
                    source.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    source.kill(); source.wait(timeout=10)
    print(json.dumps(receipt, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
