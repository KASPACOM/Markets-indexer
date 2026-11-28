"""Control-plane evidence must establish lineage before signing is possible."""
import copy
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import attest_clone as attestor


class Attestor(unittest.TestCase):
    def setUp(self):
        self.identity = {'clone_volume': 'vol-copy', 'source_volume': attestor.SOURCE_VOLUME,
                         'snapshot_id': 'snap-copy', 'source_revision': 'source-sha',
                         'decoder_revision': 'decoder-sha'}
        self.snapshot = {'OwnerId': attestor.ACCOUNT, 'VolumeId': attestor.SOURCE_VOLUME,
                         'State': 'completed', 'Encrypted': True, 'SnapshotId': 'snap-copy',
                         'StartTime': '2026-11-28T19:00:00Z'}
        self.volume = {'VolumeId': 'vol-copy', 'SnapshotId': 'snap-copy', 'Encrypted': True,
                       'Attachments': [{'InstanceId': 'i-copy', 'State': 'attached'}]}
        self.group = {'IpPermissionsEgress': [{'IpProtocol': 'tcp', 'FromPort': 0, 'ToPort': 65535,
                                             'UserIdGroupPairs': [{'GroupId': attestor.ISOLATION_GROUP}]}]}
        self.instance = {'SecurityGroups': [{'GroupId': attestor.ISOLATION_GROUP}]}
        self.source_image = 'registry/indexer:source-sha'
        self.watcher = {'metadata': {'uid': 'watcher-uid'}, 'spec': {'containers': [{'image': self.source_image}]},
                        'status': {'containerStatuses': [{'state': {'running': {'startedAt': '2026-11-28T18:00:00Z'}}}]}}
        self.objects = {
            ('pod', 'markets-postgres-0', 'markets-indexer-dev'): {
                'metadata': {'uid': 'copy-uid'}, 'spec': {'nodeName': 'copy-node', 'volumes': [
                    {'persistentVolumeClaim': {'claimName': 'copy'}},
                    {'configMap': {'name': 'markets-clone-bootstrap'}}]}},
            ('pvc', 'copy', 'markets-indexer-dev'): {'metadata': {'uid': 'claim-uid', 'name': 'copy'}, 'spec': {'volumeName': 'copy-pv'}},
            ('pv', 'copy-pv', None): {'metadata': {'uid': 'volume-uid', 'name': 'copy-pv'},
                                    'spec': {'csi': {'driver': 'ebs.csi.aws.com', 'volumeHandle': 'vol-copy'}}},
            ('node', 'copy-node', None): {'metadata': {'name': 'copy-node'}, 'spec': {'providerID': 'aws:///zone/i-copy'}},
            ('pod', 'tn10-canonical-standby-0', 'graph-node'): {'spec': {'volumes': [
                {'name': 'postgres-storage', 'persistentVolumeClaim': {'claimName': 'source'}}]}},
            ('pvc', 'source', 'graph-node'): {'spec': {'volumeName': 'source-pv'}},
            ('pv', 'source-pv', None): {'spec': {'csi': {'volumeHandle': attestor.SOURCE_VOLUME}}},
            ('deployment', 'tn10-indexer-wrpc-watch', 'graph-node'): {'spec': {
                'template': {'spec': {'containers': [{'image': self.source_image}]}}, 'selector': {'matchLabels': {'app': 'watcher'}}}},
            ('configmap', 'markets-clone-bootstrap', 'markets-indexer-dev'): {'data': {
                'bootstrap_clone.sh': (attestor.ROOT / 'scripts/dev/bootstrap_clone.sh').read_text()}},
        }

    def collect(self, compatibility=0):
        results = {'describe-volumes': {'Volumes': [self.volume]},
                   'describe-snapshots': {'Snapshots': [self.snapshot]},
                   'describe-instances': {'Reservations': [{'Instances': [self.instance]}]},
                   'describe-security-groups': {'SecurityGroups': [self.group]}}
        def pg(namespace, pod, user, database, query):
            if 'metadata' in query:
                return json.dumps(self.identity)
            if namespace == 'graph-node':
                return json.dumps({'id': 'system-id', 'started': '2026-11-28T18:00:00Z'})
            return 'system-id'
        with patch.object(attestor, 'kube', side_effect=lambda k, n, ns=None: self.objects[k, n, ns]), \
                patch.object(attestor, 'aws', side_effect=lambda action, *args: results[action]), \
                patch.object(attestor, 'pg', side_effect=pg), \
                patch.object(attestor, 'run', return_value=json.dumps({'items': [self.watcher]})), \
                patch.object(attestor.subprocess, 'run', return_value=SimpleNamespace(returncode=compatibility)):
            return attestor.collect('markets-indexer-dev', 'markets-postgres-0')

    def test_complete_control_plane_chain_collected(self):
        record = self.collect()
        self.assertEqual(record['identity'], self.identity)
        self.assertEqual(record['pod_uid'], 'copy-uid')
        self.assertEqual(record['evidence']['volume']['VolumeId'], 'vol-copy')

    def test_incomplete_or_wrong_snapshot_rejected(self):
        original = copy.deepcopy(self.snapshot)
        for key, value in [('State', 'pending'), ('Encrypted', False), ('OwnerId', 'other'), ('VolumeId', 'vol-other')]:
            with self.subTest(key=key):
                self.snapshot = dict(original, **{key: value})
                with self.assertRaises(ValueError):
                    self.collect()

    def test_unattached_or_different_volume_rejected(self):
        self.volume['Attachments'] = []
        with self.assertRaisesRegex(ValueError, 'not attached'):
            self.collect()

    def test_additional_security_group_rejected(self):
        self.instance['SecurityGroups'].append({'GroupId': 'sg-unreviewed'})
        with self.assertRaisesRegex(ValueError, 'unreviewed node'):
            self.collect()

    def test_source_postgres_egress_rejected(self):
        self.group['IpPermissionsEgress'].append({'IpProtocol': 'tcp', 'FromPort': 5432, 'ToPort': 5432,
                                                'IpRanges': [{'CidrIp': '0.0.0.0/0'}]})
        with self.assertRaisesRegex(ValueError, 'not isolated'):
            self.collect()

    def test_runtime_restart_after_capture_rejected(self):
        self.watcher['status']['containerStatuses'][0]['state']['running']['startedAt'] = '2026-11-28T20:00:00Z'
        with self.assertRaisesRegex(ValueError, 'runtime continuity'):
            self.collect()

    def test_incompatible_decoder_rejected(self):
        with self.assertRaisesRegex(ValueError, 'compatibility'):
            self.collect(compatibility=1)

    def test_changed_bootstrap_rejected(self):
        self.objects['configmap', 'markets-clone-bootstrap', 'markets-indexer-dev']['data']['bootstrap_clone.sh'] += '\n# altered\n'
        with self.assertRaisesRegex(ValueError, 'unreviewed bootstrap'):
            self.collect()


if __name__ == '__main__':
    unittest.main()
