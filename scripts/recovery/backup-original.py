#!/usr/bin/env python3
"""Back up the frozen original PostgreSQL cluster on Hetzner, including all DBs.

This command never stops services. The handoff/freeze must already be complete.
It preserves partial output on failure and does not claim a restore was tested.
"""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess

ROOT = Path('/srv/agent1-dev-reset-20261223')
FROZEN_UNITS = (
    'markets-api.service', 'markets-writer.service', 'markets-repair.service', 'markets-projector.service',
    'markets-finish-capacity-handoff-v3-20261223.service',
    'markets-retention.timer', 'markets-retention.service',
    'markets-undo-retention.timer', 'markets-undo-retention.service',
)

PRODUCER_CONTAINERS = ('markets-api', 'markets-writer', 'markets-repair')


def freeze_blockers(observations):
    blockers = []
    for unit in FROZEN_UNITS:
        state = observations.get('units', {}).get(unit, {})
        # A missing unit or unreadable status is not proof of a frozen writer.
        if state.get('LoadState') != 'loaded' or state.get('ActiveState') not in ('inactive', 'failed') or state.get('MainPID', '0') != '0':
            blockers.append(unit)
    for name in PRODUCER_CONTAINERS:
        state = observations.get('containers', {}).get(name, {})
        if state.get('absent') is True:
            continue
        if (state.get('Status') not in ('exited', 'created', 'dead')
                or any(state.get(key) is not False for key in ('Running', 'Paused', 'Restarting'))
                or type(state.get('Pid')) is not int or state['Pid'] != 0):
            blockers.append('container:' + name)
    return blockers


def inspect():
    states = {}
    for unit in FROZEN_UNITS:
        result = subprocess.run(['systemctl', 'show', unit,
                                 '--property=LoadState,ActiveState,SubState,MainPID'],
                                text=True, capture_output=True, check=True)
        states[unit] = dict(line.split('=', 1) for line in result.stdout.splitlines())
    # A failed systemd Docker client can leave its workload alive. Query Docker
    # independently and retain only state fields, never container environments.
    present = set(subprocess.check_output(
        ['docker', 'ps', '-a', '--format', '{{.Names}}'], text=True, timeout=10).splitlines())
    containers = {}
    for name in PRODUCER_CONTAINERS:
        if name not in present:
            containers[name] = {'absent': True}
            continue
        state = json.loads(subprocess.check_output(
            ['docker', 'inspect', '--format', '{{json .State}}', name], text=True, timeout=10))
        containers[name] = {key: state.get(key) for key in ('Status', 'Running', 'Paused', 'Restarting', 'Pid')}
    return {'units': states, 'containers': containers}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    states = inspect()
    blockers = freeze_blockers(states)
    if blockers or not args.apply:
        print(json.dumps({'ready': not blockers, 'blockingProducers': blockers,
                          'writesOriginalDatabase': False, 'applied': False}, indent=2))
        return 2 if blockers else 0
    if not (ROOT / 'provision.json').is_file():
        raise ValueError('missing isolated-installation provision record')
    available = shutil.disk_usage(ROOT).free - 200 * 1024**3
    estimate = subprocess.check_output(['docker', 'exec', '-u', 'postgres', 'markets-postgres',
        'psql', '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-U', 'markets_admin', '-d', 'postgres',
        '-c', "SELECT (SELECT sum(pg_database_size(oid)) FROM pg_database)+(SELECT coalesce(sum(size),0) FROM pg_ls_waldir());"], text=True)
    if available < int(estimate.strip()) * 1.1:
        raise ValueError('insufficient worst-case backup space plus 200 GiB headroom')
    os.umask(0o077)
    directory = ROOT / 'original-cluster-backup'
    directory.mkdir(mode=0o700, exist_ok=False)
    partial = directory / 'base.tar.gz.partial'
    command = ['docker', 'exec', '-u', 'postgres', 'markets-postgres', 'pg_basebackup',
               '-U', 'markets_admin', '--pgdata=-', '--format=tar', '--wal-method=fetch',
               '--checkpoint=spread', '--compress=gzip', '--manifest-checksums=SHA256']
    started = datetime.datetime.now(datetime.timezone.utc).isoformat()
    with partial.open('xb') as archive, (directory / 'backup.stderr').open('xb') as errors:
        def limit_output():
            resource.setrlimit(resource.RLIMIT_FSIZE, (available, available))
        result = subprocess.run(command, stdout=archive, stderr=errors, timeout=10800,
                                preexec_fn=limit_output)
        archive.flush(); os.fsync(archive.fileno())
    if result.returncode:
        raise RuntimeError('cluster backup failed; retained partial output and private stderr')
    # Detect a producer resuming while the backup was in progress. The cluster
    # archive can still be useful, but it does not certify the intended freeze.
    after = inspect()
    if freeze_blockers(after):
        raise RuntimeError('producer resumed during backup; freeze qualification failed')
    archive = directory / 'base.tar.gz'
    partial.rename(archive)
    digest = hashlib.sha256()
    with archive.open('rb') as stream:
        for block in iter(lambda: stream.read(1024*1024), b''):
            digest.update(block)
    receipt = {'format': 'tn10-original-cluster-backup/1', 'startedAt': started,
               'finishedAt': datetime.datetime.now(datetime.timezone.utc).isoformat(),
               'file': archive.name, 'bytes': archive.stat().st_size, 'sha256': digest.hexdigest(),
               'sourceContainer': 'markets-postgres', 'postgresMajor': 16,
               'includesServingDatabases': True, 'freezeBefore': states, 'freezeAfter': after,
               'offMachineCopyVerified': False, 'restoreVerified': False}
    with (directory / 'backup.json').open('x') as out:
        json.dump(receipt, out, indent=2); out.write('\n'); out.flush(); os.fsync(out.fileno())
    print(json.dumps({'backup': str(directory), 'restoreVerified': False}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
