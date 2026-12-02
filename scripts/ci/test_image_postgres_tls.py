"""Exercise both shipped binaries against TLS PostgreSQL, without live services.

The intentionally wrong shadow identity proves authenticated SQL was reached.
Wrong CA and hostname must instead fail at certificate verification.
"""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid


def run(args, *, check=True):
    p = subprocess.run(args, text=True, capture_output=True, timeout=90)
    if check and p.returncode:
        raise RuntimeError(f'{args[0]} failed: {p.stderr[-2000:]}')
    return p


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('image')
    args = parser.parse_args()
    name = 'markets-tls-' + uuid.uuid4().hex
    db = name + '-db'
    with tempfile.TemporaryDirectory() as tmp:
        certs = Path(tmp)
        certs.chmod(0o755)
        def openssl(*cmd):
            run(['openssl', *cmd])
        for ca in ('ca', 'other'):
            openssl('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
                    '-subj', '/CN=' + ca, '-keyout', str(certs / (ca + '.key')),
                    '-out', str(certs / (ca + '.crt')))
        openssl('req', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=pg',
                '-keyout', str(certs / 'server.key'), '-out', str(certs / 'server.csr'))
        (certs / 'ext').write_text('subjectAltName=DNS:pg\nextendedKeyUsage=serverAuth\n')
        openssl('x509', '-req', '-days', '1', '-in', str(certs / 'server.csr'),
                '-CA', str(certs / 'ca.crt'), '-CAkey', str(certs / 'ca.key'),
                '-CAcreateserial', '-extfile', str(certs / 'ext'), '-out', str(certs / 'server.crt'))
        for path in certs.glob('*.crt'):
            path.chmod(0o644)
        run(['docker', 'network', 'create', '--internal', name])
        try:
            run(['docker', 'run', '-d', '--name', db, '--network', name,
                 '--network-alias', 'pg', '--network-alias', 'wrong-host',
                 '--memory', '256m', '--cpus', '1', '-v', f'{tmp}:/fixture:ro',
                 '-e', 'POSTGRES_PASSWORD=tls_fixture_only', '--entrypoint', 'bash',
                 os.environ.get('TLS_POSTGRES_IMAGE', 'postgres:16-bookworm@sha256:cd0e9518bda5f2ea667ff84d22795d089720c883f288e215d97ce57437e8ef37'), '-ceu',
                 'install -o postgres -g postgres -m 600 /fixture/server.key /tmp/server.key; '
                 'exec docker-entrypoint.sh postgres -c ssl=on '
                 '-c ssl_cert_file=/fixture/server.crt -c ssl_key_file=/tmp/server.key'])
            for _ in range(60):
                if run(['docker', 'exec', db, 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres'], check=False).returncode == 0:
                    break
                time.sleep(1)
            else:
                raise RuntimeError('TLS PostgreSQL startup timed out')
            run(['docker', 'exec', db, 'psql', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', '-c',
                 "CREATE SCHEMA shadow_v2; CREATE TABLE shadow_v2.identity(network text,instance_id uuid,format_version int); "
                 "INSERT INTO shadow_v2.identity VALUES('deliberately_wrong_network','11111111-1111-1111-1111-111111111111',1);"])
            for binary, variable, command in [
                ('tn10-shadow-indexer', 'SHADOW_DATABASE_URL', ['status']),
                ('covenant-tools-api', 'DATABASE_URL', []),
            ]:
                for host, ca, valid in [('pg', 'ca', True), ('pg', 'other', False), ('wrong-host', 'ca', False)]:
                    url = f'postgresql://postgres:tls_fixture_only@{host}:5432/postgres?sslmode=verify-full&sslrootcert=/fixture/{ca}.crt'
                    p = run(['docker', 'run', '--rm', '--network', name, '--memory', '512m', '--cpus', '1',
                             '-v', f'{tmp}:/fixture:ro', '-e', variable + '=' + url,
                             '-e', 'SHADOW_INSTANCE_ID=11111111-1111-1111-1111-111111111111',
                             '--entrypoint', binary, args.image, *command], check=False)
                    output = p.stdout + p.stderr
                    if p.returncode == 0:
                        raise AssertionError('intentionally invalid fixture unexpectedly accepted')
                    if valid:
                        if 'shadow database identity mismatch' not in output:
                            raise AssertionError(f'{binary}: verified TLS did not reach identity validation: {output[-1500:]}')
                    elif ('invalid peer certificate' not in output
                          or ('UnknownIssuer' if ca == 'other' else 'certificate not valid for name') not in output
                          or 'shadow database identity mismatch' in output
                          or 'built without TLS support' in output):
                        raise AssertionError(f'{binary}: expected certificate rejection: {output[-1500:]}')
                    print(f'PASS {binary}: ' + ('TLS authentication reached identity validation' if valid else f'rejected {host}/{ca}'))
        finally:
            run(['docker', 'rm', '-f', '-v', db], check=False)
            run(['docker', 'network', 'rm', name], check=False)


if __name__ == '__main__':
    main()
