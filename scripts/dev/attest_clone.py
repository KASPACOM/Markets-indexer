#!/usr/bin/env python3
"""VPS-side, read-only control-plane verification followed by offline signing."""
import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path
import subprocess
import time

ROOT = Path(__file__).resolve().parents[2]
ACCOUNT = '009160070963'
REGION = 'eu-central-1'
SOURCE_VOLUME = 'vol-0b99bebf1b3d206a2'
ISOLATION_GROUP = 'sg-059089fa4d908ff96'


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
    return datetime.fromisoformat(value.replace('Z', '+00:00')).timestamp()


def collect(namespace, pod_name):
    require(namespace == 'markets-indexer-dev', 'wrong target namespace')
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
    source_pod = kube('pod', 'tn10-canonical-standby-0', 'graph-node')
    source_claim = next(v['persistentVolumeClaim']['claimName'] for v in source_pod['spec']['volumes'] if v['name'] == 'postgres-storage')
    source_pv = kube('pv', kube('pvc', source_claim, 'graph-node')['spec']['volumeName'])
    require(source_pv['spec']['csi']['volumeHandle'] == SOURCE_VOLUME, 'source volume changed')
    src = json.loads(pg('graph-node', 'tn10-canonical-standby-0', 'postgres', 'tn10_indexer_dev',
                       "SELECT json_build_object('id',system_identifier::text,'started',pg_postmaster_start_time()) FROM pg_control_system()"))
    require(timestamp(src['started']) < timestamp(snapshot['StartTime']), 'source restarted since capture; provenance requires review')
    target_id = pg(namespace, pod_name, 'markets_seed_admin', 'markets_v2_dev', 'SELECT system_identifier::text FROM pg_control_system()')
    require(src['id'] == target_id, 'PostgreSQL system differs from source')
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
                         'source_image': source_image, 'source_postmaster_started': src['started'],
                         'source_watcher_uid': watcher['metadata']['uid'],
                         'bootstrap_sha256': hashlib.sha256(script.encode()).hexdigest()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pod', default='markets-postgres-0')
    parser.add_argument('--output', required=True)
    parser.add_argument('--signing-key', required=True)
    args = parser.parse_args()
    record = collect('markets-indexer-dev', args.pod)
    directory = Path(args.output)
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    artifact = directory / 'attestation.json'
    artifact.write_text(json.dumps(record, indent=2) + '\n')
    subprocess.run(['openssl', 'pkeyutl', '-sign', '-inkey', args.signing_key, '-rawin', '-in', str(artifact),
                    '-out', str(directory / 'attestation.sig')], check=True, timeout=10)
    (directory / 'identity.json').write_text(json.dumps(record['identity'], indent=2) + '\n')
    print(json.dumps({'attested_pod_uid': record['pod_uid'], 'output': str(directory)}))


if __name__ == '__main__': main()
