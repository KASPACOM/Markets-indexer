"""Verify signed bytes and the executing workload's live immutable PVC binding."""
import base64
import json
import os
from pathlib import Path
import ssl
import stat
import subprocess
import tempfile
import time
from urllib.request import HTTPSHandler, ProxyHandler, Request, build_opener

ROOT = Path(__file__).resolve().parents[2]
TRUSTED_KEY = ROOT / 'scripts/dev/seed-attestor.pub'
IDENTITY_DIR = Path('/run/seed-identity')
SERVICE_ACCOUNT = Path('/var/run/secrets/kubernetes.io/serviceaccount')


def read_regular(path, limit):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError('provenance artifact must be a regular file')
        with os.fdopen(fd, 'rb', closefd=False) as stream:
            data = stream.read(limit + 1)
        if len(data) > limit:
            raise ValueError('provenance artifact size exceeded')
        return data
    finally:
        os.close(fd)


def projected_value(name):
    if not os.statvfs(IDENTITY_DIR).f_flag & os.ST_RDONLY:
        raise ValueError('workload identity projection must be read-only')
    path = (IDENTITY_DIR / name).resolve(strict=True)
    if IDENTITY_DIR not in path.parents or path.stat().st_uid != 0 or path.stat().st_mode & 0o022:
        raise ValueError('unprotected workload identity projection')
    return read_regular(path, 256).decode().strip()


def live_topology(attestation):
    uid, name, namespace = (projected_value(k) for k in ('pod_uid', 'pod_name', 'namespace'))
    if uid != attestation['pod_uid'] or namespace != 'markets-indexer-dev':
        raise ValueError('executing workload differs from attested pod')
    token = SERVICE_ACCOUNT.joinpath('token').read_text().strip()
    payload = token.split('.')[1]
    claims = json.loads(base64.urlsafe_b64decode(payload + '=' * (-len(payload) % 4)))['kubernetes.io']
    if claims['pod']['uid'] != uid or claims['pod']['name'] != name or claims['namespace'] != namespace:
        raise ValueError('bound service-account token differs from executing workload')
    opener = build_opener(ProxyHandler({}), HTTPSHandler(context=ssl.create_default_context(cafile=str(SERVICE_ACCOUNT / 'ca.crt'))))
    def get(path):
        request = Request('https://kubernetes.default.svc' + path, headers={'Authorization': 'Bearer ' + token})
        with opener.open(request, timeout=5) as response:
            data = response.read(1024 * 1024 + 1)
            if len(data) > 1024 * 1024: raise ValueError('Kubernetes response exceeds bound')
            return json.loads(data)
    # Successful requests also authenticate the bound token with Kubernetes.
    pod = get('/api/v1/namespaces/' + namespace + '/pods/' + name)
    evidence = attestation['evidence']
    pvc = get('/api/v1/namespaces/' + namespace + '/persistentvolumeclaims/' + evidence['pvc_name'])
    pv = get('/api/v1/persistentvolumes/' + evidence['pv_name'])
    if (pod['metadata']['uid'] != uid or pod['spec']['nodeName'] != evidence['node_name']
            or not any(v.get('persistentVolumeClaim', {}).get('claimName') == evidence['pvc_name'] for v in pod['spec']['volumes'])
            or pvc['metadata']['uid'] != evidence['pvc_uid'] or pvc['spec']['volumeName'] != evidence['pv_name']
            or pv['metadata']['uid'] != evidence['pv_uid'] or pv['spec']['claimRef']['uid'] != evidence['pvc_uid']
            or pv['spec']['csi']['driver'] != 'ebs.csi.aws.com'
            or pv['spec']['csi']['volumeHandle'] != attestation['identity']['clone_volume']):
        raise ValueError('live PVC/PV attachment differs from attested clone')


def verify(c, expected):
    data = read_regular(os.environ['SHADOW_CLONE_ATTESTATION'], 65536)
    signature = read_regular(os.environ['SHADOW_CLONE_SIGNATURE'], 64)
    if len(signature) != 64: raise ValueError('invalid provenance signature size')
    # Anonymous open file descriptors bind OpenSSL to these exact captured bytes.
    # Replacing either original path cannot change what gets verified or parsed.
    with tempfile.TemporaryFile() as record, tempfile.TemporaryFile() as sig:
        record.write(data); record.flush(); record.seek(0)
        sig.write(signature); sig.flush(); sig.seek(0)
        result = subprocess.run(['openssl', 'pkeyutl', '-verify', '-pubin', '-inkey', str(TRUSTED_KEY),
                                 '-rawin', '-in', '/proc/self/fd/' + str(record.fileno()),
                                 '-sigfile', '/proc/self/fd/' + str(sig.fileno())],
                                pass_fds=(record.fileno(), sig.fileno()), capture_output=True, timeout=10)
    if result.returncode: raise ValueError('untrusted clone provenance signature')
    attestation = json.loads(data)
    if (attestation.get('format') != 'markets-clone-attestation/1'
            or attestation.get('identity') != expected or attestation.get('account') != '009160070963'
            or not 0 <= time.time() - attestation.get('observed_at', 0) <= 86400):
        raise ValueError('clone provenance identity or freshness mismatch')
    live_topology(attestation)
    system_id = str(c.execute('SELECT system_identifier FROM pg_control_system()').fetchone()[0])
    if system_id != attestation.get('postgres_system_id'):
        raise ValueError('PostgreSQL provenance mismatch')
    if not c.execute('SELECT %s::pg_lsn <= (pg_control_checkpoint()).redo_lsn', (expected['recovered_lsn'],)).fetchone()[0]:
        raise ValueError('clone recovery position precedes attested baseline')
    return attestation
