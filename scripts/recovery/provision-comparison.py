#!/usr/bin/env python3
"""Create only isolated Agent 1 comparison databases; never touches originals.

Run on the Hetzner host. Preview is the default. Applying requires an explicit
flag and aborts if any target directory, network, container or port is occupied.
No indexer is started and no application routing is changed.
"""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import uuid

ROOT = Path('/srv/agent1-dev-reset-20261223')
POSTGRES = 'postgres@sha256:13549a9e842d6c688c77087e518976f54fa998fb961eeb642e9f86ff0af27caa'
INSTALLATIONS = {
    'legacy': {'databasePort': 55433, 'apiPort': 18081, 'metricsPort': 19091,
               'sourceRevision': '73797ff85aee6b83b8912fe1064c34959a8a7f79'},
    'markets': {'databasePort': 55434, 'apiPort': 18082, 'metricsPort': 19092,
                'sourceRevision': '73903e0be7583343f34334d917e7a47bb987c9d1'},
}


def run(*args):
    return subprocess.check_output(args, text=True, stderr=subprocess.PIPE).strip()


def preflight():
    if ROOT.exists():
        raise ValueError('target exists; inspect partial or previous provision, never overwrite')
    if shutil.disk_usage(ROOT.parent).free < 200 * 1024**3:
        raise ValueError('less than 200 GiB free headroom')
    existing = set(run('docker', 'ps', '-a', '--format', '{{.Names}}').splitlines())
    networks = set(run('docker', 'network', 'ls', '--format', '{{.Name}}').splitlines())
    run('docker', 'image', 'inspect', POSTGRES)
    for name, spec in INSTALLATIONS.items():
        prefix = 'agent1-' + name
        if prefix + '-postgres' in existing or prefix in networks:
            raise ValueError('comparison resource name is already in use')
        for field in ('databasePort', 'apiPort', 'metricsPort'):
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', spec[field]))


def apply():
    preflight()
    os.umask(0o077)
    ROOT.mkdir(mode=0o700)
    receipt = {'format': 'tn10-isolated-comparison-provision/1', 'postgresImage': POSTGRES,
               'publicTrafficEnabled': False, 'installations': {}}
    receipt_path = ROOT / 'provision.json'
    for name, spec in INSTALLATIONS.items():
        prefix = 'agent1-' + name
        directory = ROOT / name
        directory.mkdir(mode=0o700)
        data = directory / 'postgres'
        data.mkdir(mode=0o700)
        password = secrets.token_hex(32)
        environment = directory / 'postgres.env'
        environment.write_text('POSTGRES_USER=' + name + '_admin\nPOSTGRES_DB=' + name +
                               '_baseline\nPOSTGRES_PASSWORD=' + password + '\n')
        os.chmod(environment, 0o600)
        spec = {**spec, 'instanceId': str(uuid.uuid4()), 'network': prefix,
                'container': prefix + '-postgres', 'directory': str(directory),
                'state': 'creating', 'credentialFile': str(environment)}
        receipt['installations'][name] = spec
        receipt_path.write_text(json.dumps(receipt, indent=2) + '\n')
        run('docker', 'network', 'create', '--label', 'owner=agent1-dev-reset-20261223', prefix)
        run('docker', 'run', '--detach', '--name', spec['container'], '--network', prefix,
            '--label', 'owner=agent1-dev-reset-20261223', '--restart', 'unless-stopped',
            '--memory', '2g', '--cpus', '2', '--shm-size', '256m',
            '--publish', f'127.0.0.1:{spec["databasePort"]}:5432',
            '--mount', f'type=bind,source={data},target=/var/lib/postgresql/data',
            '--env-file', str(environment), POSTGRES)
        spec['state'] = 'database-started-unqualified'
        receipt_path.write_text(json.dumps(receipt, indent=2) + '\n')
    print(json.dumps(receipt, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    if args.apply:
        apply()
    else:
        preflight()
        print(json.dumps({'root': str(ROOT), 'postgresImage': POSTGRES,
                          'installations': INSTALLATIONS, 'willStartIndexers': False}, indent=2))


if __name__ == '__main__':
    main()
