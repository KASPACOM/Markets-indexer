#!/usr/bin/env python3
"""Back up the frozen original PostgreSQL cluster on Hetzner, including all DBs.

This command never stops services. The handoff/freeze must already be complete.
It preserves local partial archives or stream diagnostics on failure and does
not claim a restore was tested.
"""
import argparse
import datetime
import hashlib
import http.client
import json
import os
from pathlib import Path
import resource
import shutil
import socket
import subprocess
import sys
import time

ROOT = Path('/srv/agent1-dev-reset-20261223')
DOCKER = ['docker', '--host', 'unix:///var/run/docker.sock']
FROZEN_UNITS = (
    'markets-api.service', 'markets-writer.service', 'markets-repair.service', 'markets-projector.service',
    'markets-finish-capacity-handoff-v3-20261223.service',
    'markets-retention.timer', 'markets-retention.service',
    'markets-undo-retention.timer', 'markets-undo-retention.service',
)

PRODUCER_CONTAINERS = ('markets-api', 'markets-writer', 'markets-repair')
ACTIVATION_FIELDS = ('InvocationID', 'ActiveEnterTimestampMonotonic', 'InactiveEnterTimestampMonotonic')


def activation_fields(unit):
    return ACTIVATION_FIELDS + (('ExecMainStartTimestampMonotonic',) if unit.endswith('.service') else ())


def unit_state(unit):
    properties = ('LoadState', 'ActiveState', 'SubState', 'MainPID') + activation_fields(unit)
    result = subprocess.run(['systemctl', 'show', unit, '--property=' + ','.join(properties)],
                            text=True, capture_output=True, check=True, timeout=10)
    return dict(line.split('=', 1) for line in result.stdout.splitlines())


def docker_epoch():
    state = unit_state('docker.service')
    if (state.get('LoadState') != 'loaded' or state.get('ActiveState') != 'active'
            or not state.get('InvocationID') or not state.get('ExecMainStartTimestampMonotonic')):
        raise RuntimeError('cannot establish Docker event-history continuity')
    return {key: state[key] for key in ('InvocationID', 'ExecMainStartTimestampMonotonic')}


class DockerConnection(http.client.HTTPConnection):
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect('/var/run/docker.sock')


def interval_events(since_ns):
    # Subscribe before a future deadline. A retrospective --until query can
    # lose events evicted by activity between that deadline and registration.
    until_ns = time.time_ns() + 5_000_000_000
    connection = DockerConnection('localhost', timeout=10)
    try:
        connection.request('GET', f'/events?since={since_ns // 10**9 - 1}'
            f'&until={until_ns // 10**9}.{until_ns % 10**9:09d}')
        response = connection.getresponse()
        if response.status != 200 or time.time_ns() >= until_ns:
            raise RuntimeError('Docker event subscription was not established before its deadline')
        events = []
        while True:
            line = response.readline(1024 * 1024 + 1)
            if not line:
                break
            # Moby flushes HTTP headers BEFORE registering the subscriber.
            # An actual complete event received before the cutoff proves that
            # registration/cache capture happened in time. Backup's own exec
            # events provide evidence; an empty stream cannot certify a freeze.
            if not events and time.time_ns() >= until_ns:
                raise RuntimeError('first Docker event arrived after its deadline')
            if len(line) > 1024 * 1024 or not line.endswith(b'\n'):
                raise RuntimeError('invalid or oversized Docker event record')
            events.append(json.loads(line))
            if len(events) >= 256:
                raise RuntimeError('Docker event history reached its retention limit; freeze unproven')
        if not events:
            raise RuntimeError('no Docker event acknowledged subscription before deadline')
        if time.time_ns() < until_ns:
            raise RuntimeError('Docker event subscription ended before its deadline')
        return events, until_ns
    finally:
        connection.close()


def audit_interval(before, after, epoch, since_ns, monotonic_ns, capture_end_ns, capture_end_monotonic_ns):
    """Reject brief activations, removed containers and incomplete event history.

    Docker keeps only its last 256 events. Query ALL events, without a producer
    filter, and fail closed at that limit so eviction cannot hide a restart.
    A daemon restart invalidates its history even when both endpoint checks pass.
    """
    for unit in FROZEN_UNITS:
        for field in activation_fields(unit):
            initial = before.get('units', {}).get(unit, {}).get(field)
            final = after.get('units', {}).get(unit, {}).get(field)
            if initial is None or final != initial:
                raise RuntimeError('producer activation during backup: ' + unit)
    elapsed_ns = capture_end_monotonic_ns - monotonic_ns
    if capture_end_ns < since_ns or elapsed_ns < 0 or abs((capture_end_ns - since_ns) - elapsed_ns) > 1_000_000_000:
        raise RuntimeError('clock discontinuity prevents freeze qualification')
    if docker_epoch() != epoch:
        raise RuntimeError('Docker restarted during backup; event history is incomplete')
    events, until_ns = interval_events(since_ns)
    if len(events) >= 256:
        raise RuntimeError('Docker event history reached its retention limit; freeze unproven')
    for event in events:
        if not isinstance(event, dict) or not isinstance(event.get('Actor'), dict):
            raise RuntimeError('unrecognized Docker event; freeze unproven')
        attributes = event['Actor'].get('Attributes', {})
        if not isinstance(attributes, dict):
            raise RuntimeError('unrecognized Docker event attributes; freeze unproven')
        if event.get('Type') == 'container' and attributes.get('name') in PRODUCER_CONTAINERS:
            raise RuntimeError('producer lifecycle activity during backup: ' + attributes['name'])
    if docker_epoch() != epoch:
        raise RuntimeError('Docker restarted while reading event history')
    if abs((time.time_ns() - since_ns) - (time.monotonic_ns() - monotonic_ns)) > 1_000_000_000:
        raise RuntimeError('clock discontinuity prevents freeze qualification')
    # Retain counts and epochs only. Event labels can contain private values.
    return {'sinceNs': since_ns, 'untilNs': capture_end_ns,
            'eventObservationUntilNs': until_ns, 'dockerEpoch': epoch,
            'eventCount': len(events), 'historyLimit': 256, 'activationFields': list(ACTIVATION_FIELDS)}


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
        states[unit] = unit_state(unit)
    # A failed systemd Docker client can leave its workload alive. Query Docker
    # independently and retain only state fields, never container environments.
    present = set(subprocess.check_output(
        DOCKER + ['ps', '-a', '--format', '{{.Names}}'], text=True, timeout=10).splitlines())
    containers = {}
    for name in PRODUCER_CONTAINERS:
        if name not in present:
            containers[name] = {'absent': True}
            continue
        state = json.loads(subprocess.check_output(
            DOCKER + ['inspect', '--format', '{{json .State}}', name], text=True, timeout=10))
        containers[name] = {key: state.get(key) for key in ('Status', 'Running', 'Paused', 'Restarting', 'Pid')}
    return {'units': states, 'containers': containers}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--stream-stdout', action='store_true',
                        help='send archive bytes to a checked off-machine receiver; requires --apply')
    args = parser.parse_args()
    if args.stream_stdout and not args.apply:
        parser.error('--stream-stdout requires --apply')
    epoch = docker_epoch() if args.apply else None
    states = inspect()
    blockers = freeze_blockers(states)
    if blockers or not args.apply:
        print(json.dumps({'ready': not blockers, 'blockingProducers': blockers,
                          'writesOriginalDatabase': False, 'applied': False}, indent=2),
              file=sys.stderr if args.stream_stdout else sys.stdout)
        return 2 if blockers else 0
    if not (ROOT / 'provision.json').is_file():
        raise ValueError('missing isolated-installation provision record')
    available = shutil.disk_usage(ROOT).free - 200 * 1024**3
    estimate = subprocess.check_output(DOCKER + ['exec', '-u', 'postgres', 'markets-postgres',
        'psql', '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-U', 'markets_admin', '-d', 'postgres',
        '-c', "SELECT (SELECT sum(pg_database_size(oid)) FROM pg_database)+(SELECT coalesce(sum(size),0) FROM pg_ls_waldir());"], text=True)
    if available <= 0 or (not args.stream_stdout and available < int(estimate.strip()) * 1.1):
        raise ValueError('insufficient worst-case backup space plus 200 GiB headroom')
    os.umask(0o077)
    directory = ROOT / 'original-cluster-backup'
    directory.mkdir(mode=0o700, exist_ok=False)
    partial = directory / 'base.tar.gz.partial'
    command = DOCKER + ['exec', '-u', 'postgres', 'markets-postgres', 'pg_basebackup',
               '-U', 'markets_admin', '--pgdata=-', '--format=tar', '--wal-method=fetch',
               '--checkpoint=spread', '--compress=gzip:1', '--manifest-checksums=SHA256']
    started = datetime.datetime.now(datetime.timezone.utc).isoformat()
    with (directory / 'backup.stderr').open('xb') as errors:
        if args.stream_stdout:
            since_ns, monotonic_ns = time.time_ns(), time.monotonic_ns()
            result = subprocess.run(command, stdout=sys.stdout.buffer, stderr=errors, timeout=10800)
            sys.stdout.buffer.flush()
        else:
            with partial.open('xb') as archive:
                def limit_output():
                    resource.setrlimit(resource.RLIMIT_FSIZE, (available, available))
                since_ns, monotonic_ns = time.time_ns(), time.monotonic_ns()
                result = subprocess.run(command, stdout=archive, stderr=errors, timeout=10800,
                                        preexec_fn=limit_output)
                archive.flush(); os.fsync(archive.fileno())
    capture_end_ns, capture_end_monotonic_ns = time.time_ns(), time.monotonic_ns()
    if result.returncode:
        raise RuntimeError('cluster backup failed; retained private stderr and any local partial archive')
    # Detect a producer resuming while the backup was in progress. The cluster
    # archive can still be useful, but it does not certify the intended freeze.
    after = inspect()
    if freeze_blockers(after):
        raise RuntimeError('producer resumed during backup; freeze qualification failed')
    interval = audit_interval(states, after, epoch, since_ns, monotonic_ns,
                              capture_end_ns, capture_end_monotonic_ns)
    artifact = {'transport': 'stdout', 'archiveChecksumPendingAtReceiver': True}
    if not args.stream_stdout:
        archive = directory / 'base.tar.gz'
        partial.rename(archive)
        digest = hashlib.sha256()
        with archive.open('rb') as stream:
            for block in iter(lambda: stream.read(1024*1024), b''):
                digest.update(block)
        artifact = {'file': archive.name, 'bytes': archive.stat().st_size, 'sha256': digest.hexdigest()}
    receipt = {'format': 'tn10-original-cluster-backup/2' if args.stream_stdout else 'tn10-original-cluster-backup/1', 'startedAt': started,
               'finishedAt': datetime.datetime.now(datetime.timezone.utc).isoformat(),
               **artifact,
               'sourceContainer': 'markets-postgres', 'postgresMajor': 16,
               'includesServingDatabases': True, 'freezeBefore': states, 'freezeAfter': after,
               'freezeInterval': interval,
               'offMachineCopyVerified': False, 'restoreVerified': False}
    with (directory / 'backup.json').open('x') as out:
        json.dump(receipt, out, indent=2); out.write('\n'); out.flush(); os.fsync(out.fileno())
    print(json.dumps({'backup': str(directory), 'restoreVerified': False}),
          file=sys.stderr if args.stream_stdout else sys.stdout)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
