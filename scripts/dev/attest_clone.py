#!/usr/bin/env python3
"""VPS-side, read-only control-plane verification followed by offline signing."""
import argparse
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
ACCOUNT = '009160070963'
REGION = 'eu-central-1'
SOURCE_VOLUME = 'vol-0b99bebf1b3d206a2'
ISOLATION_GROUP = 'sg-059089fa4d908ff96'
TRUSTED_KEY = ROOT / 'scripts/dev/seed-attestor.pub'


def run(args):
    return subprocess.check_output(args, timeout=30, text=True).strip()


def kube(kind, name, namespace=None):
    cmd = ['kubectl', '--context', 'dev']
    if namespace: cmd += ['-n', namespace]
    return json.loads(run(cmd + ['get', kind, name, '-o', 'json']))


def aws(action, *args):
    return json.loads(run(['aws', 'ec2', '--region', REGION, action, *args, '--output', 'json']))


def pg(namespace, pod, user, database, query):
    return run(['kubectl', '--context', 'dev', '-n', namespace, 'exec', pod, '-c', 'postgres', '--',
                'env', 'PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=5000',
                'psql', '-X', '-At', '-U', user, '-d', database, '-c', query])


def require(ok, message):
    if not ok: raise ValueError(message)


def timestamp(value):
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    require(parsed.utcoffset() is not None, 'timestamp must include timezone')
    return parsed.timestamp()


def read_regular(path, limit):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        require(stat.S_ISREG(os.fstat(fd).st_mode), 'capture must be a regular file')
        with os.fdopen(fd, 'rb', closefd=False) as stream:
            data = stream.read(limit + 1)
        require(len(data) <= limit, 'capture size exceeded')
        return data
    finally:
        os.close(fd)


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, 'duplicate capture key')
        result[key] = value
    return result


def load_capture(path, signature_path):
    data = read_regular(path, 65536)
    signature = read_regular(signature_path, 64)
    require(len(signature) == 64, 'invalid capture signature size')
    with tempfile.TemporaryFile() as record, tempfile.TemporaryFile() as sig:
        record.write(data); record.flush(); record.seek(0)
        sig.write(signature); sig.flush(); sig.seek(0)
        result = subprocess.run(['openssl', 'pkeyutl', '-verify', '-pubin', '-inkey', str(TRUSTED_KEY),
                                 '-rawin', '-in', '/proc/self/fd/' + str(record.fileno()),
                                 '-sigfile', '/proc/self/fd/' + str(sig.fileno())],
                                pass_fds=(record.fileno(), sig.fileno()), capture_output=True, timeout=10)
    require(result.returncode == 0, 'untrusted capture signature')
    def invalid_constant(value):
        raise ValueError('non-finite capture value: ' + value)
    record = json.loads(data, object_pairs_hook=unique_object, parse_constant=invalid_constant)
    require(isinstance(record, dict), 'capture must be an object')
    return {'record': record, 'sha256': hashlib.sha256(data).hexdigest()}


def capture_runtime(verified, snapshot, identity, source_pod, src, target_id, retired_source=False):
    record = verified['record']
    require(record.get('format') == 'markets-snapshot-capture-confirmation/1', 'wrong confirmation format')
    capture = record['capture']
    require(capture.get('format') == 'markets-snapshot-capture/1', 'wrong capture format')
    saved = capture['snapshot']
    for key in ('SnapshotId', 'VolumeId', 'OwnerId', 'Encrypted'):
        require(saved.get(key) == snapshot[key], 'capture snapshot mismatch: ' + key)
    start = timestamp(snapshot['StartTime'])
    require(timestamp(saved['StartTime']) == start, 'capture snapshot timestamp mismatch')
    before, after, confirmed = (timestamp(capture['observed_at']),
                                timestamp(capture['after_observed_at']), timestamp(record['observed_at']))
    require(before <= start <= after <= confirmed <= time.time()
            and after - before <= 60 and time.time() - before <= 7 * 86400,
            'capture observation order or freshness mismatch')
    require(bool(capture['watcher_uid']) and record['source_watcher_uid'] == capture['watcher_uid']
            and record['source_watcher_started'] == capture['watcher_started']
            and timestamp(capture['watcher_started']) < before,
            'capture watcher continuity mismatch')
    image = capture['source_image']
    require(image == record['source_image'] and image.endswith(':' + identity['source_revision'])
            and capture['decoder_revision'] == identity['decoder_revision'], 'capture runtime identity mismatch')
    postgres = capture['postgres']
    require(bool(capture['source_pod_uid']) and postgres['system_id'] == target_id
            and timestamp(postgres['started']) < before, 'capture PostgreSQL identity mismatch')
    if not retired_source:
        require(source_pod['metadata']['uid'] == capture['source_pod_uid']
                and postgres['system_id'] == src['id']
                and timestamp(postgres['started']) == timestamp(src['started']),
                'capture PostgreSQL continuity mismatch')
    require(postgres['replica'] is True and bool(postgres['receive_lsn'])
            and postgres['receive_lsn'] == postgres['replay_lsn'], 'capture standby was not caught up')
    return image, capture['watcher_uid']


def collect(namespace, pod_name, capture=None, retired_source=False):
    require(namespace == 'markets-indexer-dev', 'wrong target namespace')
    require(not retired_source or capture is not None, 'retired source requires signed capture')
    pod = kube('pod', pod_name, namespace)
    claims = [v['persistentVolumeClaim']['claimName'] for v in pod['spec']['volumes'] if 'persistentVolumeClaim' in v]
    require(len(claims) == 1, 'ambiguous clone PVC')
    pvc = kube('pvc', claims[0], namespace)
    pv = kube('pv', pvc['spec']['volumeName'])
    require(pv['spec']['csi']['driver'] == 'ebs.csi.aws.com', 'not an EBS clone')
    volume = aws('describe-volumes', '--volume-ids', pv['spec']['csi']['volumeHandle'])['Volumes'][0]
    snapshot = aws('describe-snapshots', '--snapshot-ids', volume['SnapshotId'])['Snapshots'][0]
    require(snapshot['OwnerId'] == ACCOUNT and snapshot['VolumeId'] == SOURCE_VOLUME, 'wrong source lineage')
    require(snapshot['State'] == 'completed' and snapshot['Encrypted'] and volume['Encrypted'], 'snapshot incomplete or unencrypted')
    node = kube('node', pod['spec']['nodeName'])
    instance = node['spec']['providerID'].split('/')[-1]
    require(any(a['InstanceId'] == instance and a['State'] == 'attached' for a in volume['Attachments']), 'volume not attached to target node')
    node_info = aws('describe-instances', '--instance-ids', instance)['Reservations'][0]['Instances'][0]
    require({g['GroupId'] for g in node_info['SecurityGroups']} == {ISOLATION_GROUP}, 'unreviewed node network access')
    group = aws('describe-security-groups', '--group-ids', ISOLATION_GROUP)['SecurityGroups'][0]
    for rule in group['IpPermissionsEgress']:
        if rule['IpProtocol'] == '-1' or rule['IpProtocol'] == 'tcp' and rule['FromPort'] <= 5432 <= rule['ToPort']:
            require(not rule.get('IpRanges') and not rule.get('Ipv6Ranges') and not rule.get('PrefixListIds')
                    and {g['GroupId'] for g in rule.get('UserIdGroupPairs', [])} == {ISOLATION_GROUP},
                    'source PostgreSQL egress is not isolated')
    identity = json.loads(pg(namespace, pod_name, 'markets_seed_admin', 'markets_v2_dev', 'SELECT metadata FROM seed_bootstrap.identity'))
    require(identity['clone_volume'] == volume['VolumeId'] and identity['source_volume'] == snapshot['VolumeId']
            and identity['snapshot_id'] == snapshot['SnapshotId'], 'bootstrap lineage differs from AWS')
    target_id = pg(namespace, pod_name, 'markets_seed_admin', 'markets_v2_dev', 'SELECT system_identifier::text FROM pg_control_system()')
    retirement = None
    if retired_source:
        standby = kube('statefulset', 'tn10-canonical-standby', 'graph-node')
        require(standby['spec'].get('replicas') == 0
                and standby['status'].get('observedGeneration') == standby['metadata']['generation']
                and standby['status'].get('replicas', 0) == 0, 'standby retirement not reconciled')
        selector = standby['spec']['selector']
        require(selector == {'matchLabels': {'app': 'tn10-canonical-standby'}}, 'unexpected standby selector')
        pods = json.loads(run(['kubectl', '--context', 'dev', '-n', 'graph-node', 'get', 'pods',
                              '-l', 'app=tn10-canonical-standby', '-o', 'json']))['items']
        require(not pods, 'standby pods still present')
        retirement = {'statefulset_uid': standby['metadata']['uid'],
                      'generation': standby['metadata']['generation'], 'replicas': 0, 'pods': 0}
        source_pod = src = None
    else:
        source_pod = kube('pod', 'tn10-canonical-standby-0', 'graph-node')
        source_claim = next(v['persistentVolumeClaim']['claimName'] for v in source_pod['spec']['volumes'] if v['name'] == 'postgres-storage')
        source_pv = kube('pv', kube('pvc', source_claim, 'graph-node')['spec']['volumeName'])
        require(source_pv['spec']['csi']['volumeHandle'] == SOURCE_VOLUME, 'source volume changed')
        src = json.loads(pg('graph-node', 'tn10-canonical-standby-0', 'postgres', 'tn10_indexer_dev',
                           "SELECT json_build_object('id',system_identifier::text,'started',pg_postmaster_start_time()) FROM pg_control_system()"))
        require(timestamp(src['started']) < timestamp(snapshot['StartTime']), 'source restarted since capture; provenance requires review')
        require(src['id'] == target_id, 'PostgreSQL system differs from source')
    if capture is not None:
        source_image, watcher_uid = capture_runtime(capture, snapshot, identity, source_pod, src, target_id, retired_source)
    else:
        deploy = kube('deployment', 'tn10-indexer-wrpc-watch', 'graph-node')
        source_image = deploy['spec']['template']['spec']['containers'][0]['image']
        require(source_image.endswith(':' + identity['source_revision']), 'source runtime changed since capture')
        selector = ','.join(k + '=' + v for k, v in deploy['spec']['selector']['matchLabels'].items())
        watchers = json.loads(run(['kubectl', '--context', 'dev', '-n', 'graph-node', 'get', 'pods', '-l', selector, '-o', 'json']))['items']
        require(len(watchers) == 1, 'source rolling or ambiguous during provenance check')
        watcher = watchers[0]
        require(watcher['spec']['containers'][0]['image'] == source_image
                and timestamp(watcher['status']['containerStatuses'][0]['state']['running']['startedAt']) < timestamp(snapshot['StartTime']),
                'cannot establish source runtime continuity through capture')
        watcher_uid = watcher['metadata']['uid']
    compatibility = subprocess.run(['git', '-C', '/root/work/tn10-shadow-v2-20261125', 'diff', '--quiet',
                                    identity['decoder_revision'], identity['source_revision'], '--',
                                    'crates/tn12-indexer-decoder', 'wallet-lab/vendor', 'crates/tn12-indexer-db/migrations'],
                                   capture_output=True, timeout=30)
    require(compatibility.returncode == 0, 'source decoder/schema compatibility not established')
    config_name = next(v['configMap']['name'] for v in pod['spec']['volumes'] if v.get('configMap', {}).get('name') == 'markets-clone-bootstrap')
    script = kube('configmap', config_name, namespace)['data']['bootstrap_clone.sh']
    require(script == (ROOT / 'scripts/dev/bootstrap_clone.sh').read_text(), 'unreviewed bootstrap program')
    return {'format': 'markets-clone-attestation/1', 'observed_at': time.time(), 'account': ACCOUNT,
            'identity': identity, 'postgres_system_id': target_id, 'pod_uid': pod['metadata']['uid'],
            'evidence': {'snapshot': snapshot, 'volume': volume, 'pv_uid': pv['metadata']['uid'],
                         'pvc_uid': pvc['metadata']['uid'], 'pvc_name': pvc['metadata']['name'],
                         'pv_name': pv['metadata']['name'], 'node_name': node['metadata']['name'], 'node_instance': instance,
                         'source_image': source_image,
                         'source_postmaster_started': (capture['record']['capture']['postgres']['started']
                                                       if retired_source else src['started']),
                         'source_retirement': retirement,
                         'source_watcher_uid': watcher_uid,
                         'runtime_evidence': ('signed_capture_retired_source' if retired_source else
                                              'signed_capture' if capture is not None else 'live_continuity'),
                         'capture_confirmation': capture,
                         'bootstrap_sha256': hashlib.sha256(script.encode()).hexdigest()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pod', default='markets-postgres-0')
    parser.add_argument('--output', required=True)
    parser.add_argument('--signing-key', required=True)
    parser.add_argument('--capture-confirmation')
    parser.add_argument('--capture-signature')
    parser.add_argument('--retired-source', action='store_true',
                        help='require reconciled standby retirement and verified signed capture')
    args = parser.parse_args()
    if bool(args.capture_confirmation) != bool(args.capture_signature):
        parser.error('capture confirmation and signature must be supplied together')
    capture = load_capture(args.capture_confirmation, args.capture_signature) if args.capture_confirmation else None
    record = collect('markets-indexer-dev', args.pod, capture, args.retired_source)
    directory = Path(args.output)
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    artifact = directory / 'attestation.json'
    artifact.write_text(json.dumps(record, indent=2) + '\n')
    subprocess.run(['openssl', 'pkeyutl', '-sign', '-inkey', args.signing_key, '-rawin', '-in', str(artifact),
                    '-out', str(directory / 'attestation.sig')], check=True, timeout=10)
    (directory / 'identity.json').write_text(json.dumps(record['identity'], indent=2) + '\n')
    print(json.dumps({'attested_pod_uid': record['pod_uid'], 'output': str(directory)}))


if __name__ == '__main__': main()
