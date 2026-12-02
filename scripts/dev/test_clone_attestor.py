"""Control-plane evidence must establish lineage before signing is possible."""
import copy
import json
from pathlib import Path
import subprocess
import tempfile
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
            ('pod', 'tn10-canonical-standby-0', 'graph-node'): {'metadata': {'uid': 'source-pod'}, 'spec': {'volumes': [
                {'name': 'postgres-storage', 'persistentVolumeClaim': {'claimName': 'source'}}]}},
            ('pvc', 'source', 'graph-node'): {'spec': {'volumeName': 'source-pv'}},
            ('pv', 'source-pv', None): {'spec': {'csi': {'volumeHandle': attestor.SOURCE_VOLUME}}},
            ('deployment', 'tn10-indexer-wrpc-watch', 'graph-node'): {'spec': {
                'template': {'spec': {'containers': [{'image': self.source_image}]}}, 'selector': {'matchLabels': {'app': 'watcher'}}}},
            ('configmap', 'markets-clone-bootstrap', 'markets-indexer-dev'): {'data': {
                'bootstrap_clone.sh': (attestor.ROOT / 'scripts/dev/bootstrap_clone.sh').read_text()}},
        }

    def collect(self, compatibility=0, capture=None, retired_source=False):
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
                patch.object(attestor, 'run', return_value=json.dumps({'items': getattr(self, 'retired_pods', []) if retired_source else [self.watcher]})), \
                patch.object(attestor.subprocess, 'run', return_value=SimpleNamespace(returncode=compatibility)), \
                patch.object(attestor.time, 'time', return_value=attestor.timestamp('2026-11-28T20:00:00Z')):
            return attestor.collect('markets-indexer-dev', 'markets-postgres-0', capture, retired_source)

    def captured(self):
        return {'sha256': 'record-digest', 'record': {
            'format': 'markets-snapshot-capture-confirmation/1',
            'observed_at': '2026-11-28T19:01:00Z',
            'source_image': self.source_image, 'source_watcher_uid': 'watcher-uid',
            'source_watcher_started': '2026-11-28T18:00:00Z',
            'capture': {'format': 'markets-snapshot-capture/1',
                'observed_at': '2026-11-28T18:59:59Z', 'after_observed_at': '2026-11-28T19:00:01Z',
                'snapshot': copy.deepcopy(self.snapshot), 'source_image': self.source_image,
                'watcher_uid': 'watcher-uid', 'watcher_started': '2026-11-28T18:00:00Z',
                'decoder_revision': 'decoder-sha', 'source_pod_uid': 'source-pod',
                'postgres': {'system_id': 'system-id', 'started': '2026-11-28T18:00:00Z',
                             'replica': True, 'receive_lsn': '1/AB', 'replay_lsn': '1/AB'}}}}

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

    def test_capture_allows_later_runtime_without_changing_historical_identity(self):
        captured = self.captured()
        self.objects['deployment', 'tn10-indexer-wrpc-watch', 'graph-node']['spec']['template']['spec']['containers'][0]['image'] = 'registry/indexer:new-sha'
        with self.assertRaisesRegex(ValueError, 'runtime changed'):
            self.collect()
        result = self.collect(capture=captured)
        self.assertEqual(result['evidence']['source_image'], self.source_image)
        self.assertEqual(result['evidence']['runtime_evidence'], 'signed_capture')
        self.assertEqual(result['evidence']['capture_confirmation'], captured)

    def test_capture_rejects_wrong_lineage_and_time(self):
        for key, value in [('SnapshotId', 'other'), ('VolumeId', 'other'), ('OwnerId', 'other'),
                           ('Encrypted', False), ('StartTime', '2026-11-28T18:00:00Z')]:
            with self.subTest(key=key):
                captured = self.captured()
                captured['record']['capture']['snapshot'][key] = value
                with self.assertRaisesRegex(ValueError, 'snapshot'):
                    self.collect(capture=captured)

    def test_capture_rejects_watcher_and_decoder_mismatch(self):
        for scope, key, value in [('record', 'source_image', 'other'),
                                  ('record', 'source_watcher_uid', 'other'),
                                  ('record', 'source_watcher_started', '2026-11-28T18:01:00Z'),
                                  ('capture', 'decoder_revision', 'other'),
                                  ('capture', 'source_image', 'registry/indexer:other')]:
            with self.subTest(scope=scope, key=key):
                captured = self.captured()
                target = captured['record'] if scope == 'record' else captured['record']['capture']
                target[key] = value
                with self.assertRaises(ValueError):
                    self.collect(capture=captured)

    def test_capture_rejects_invalid_observation_windows(self):
        for scope, key, value in [('record', 'observed_at', '2026-11-28T20:01:00Z'),
                                  ('record', 'observed_at', '2026-11-28T18:59:59Z'),
                                  ('capture', 'observed_at', '2026-11-28T19:00:01Z'),
                                  ('capture', 'observed_at', '2026-11-20T18:00:00Z'),
                                  ('capture', 'after_observed_at', '2026-11-28T18:59:59Z'),
                                  ('capture', 'after_observed_at', '2026-11-28T19:02:00Z'),
                                  ('capture', 'observed_at', '2026-11-28T18:59:59')]:
            with self.subTest(scope=scope, key=key):
                captured = self.captured()
                target = captured['record'] if scope == 'record' else captured['record']['capture']
                target[key] = value
                with self.assertRaises(ValueError):
                    self.collect(capture=captured)

    def test_capture_rejects_changed_postgres_or_uncaught_standby(self):
        for key, value in [('system_id', 'other'), ('started', '2026-11-28T17:00:00Z'),
                           ('replica', False), ('replay_lsn', '1/AC'), ('receive_lsn', None)]:
            with self.subTest(key=key):
                captured = self.captured()
                captured['record']['capture']['postgres'][key] = value
                with self.assertRaises(ValueError):
                    self.collect(capture=captured)
        captured = self.captured()
        captured['record']['capture']['source_pod_uid'] = 'replaced'
        with self.assertRaisesRegex(ValueError, 'PostgreSQL continuity'):
            self.collect(capture=captured)

    def test_capture_does_not_bypass_live_security_or_compatibility(self):
        captured = self.captured()
        with self.assertRaisesRegex(ValueError, 'compatibility'):
            self.collect(compatibility=1, capture=captured)
        self.instance['SecurityGroups'].append({'GroupId': 'unexpected'})
        with self.assertRaisesRegex(ValueError, 'unreviewed node'):
            self.collect(capture=captured)
        self.instance['SecurityGroups'].pop()
        self.volume['Attachments'] = []
        with self.assertRaisesRegex(ValueError, 'not attached'):
            self.collect(capture=captured)

    def retire(self):
        self.objects['statefulset', 'tn10-canonical-standby', 'graph-node'] = {
            'metadata': {'uid': 'retired-sts', 'generation': 4},
            'spec': {'replicas': 0, 'selector': {'matchLabels': {'app': 'tn10-canonical-standby'}}},
            'status': {'observedGeneration': 4, 'replicas': 0}}
        for key in [('pod', 'tn10-canonical-standby-0', 'graph-node'),
                    ('pvc', 'source', 'graph-node'), ('pv', 'source-pv', None)]:
            del self.objects[key]

    def test_retired_source_uses_signed_history_and_live_clone_checks(self):
        self.retire()
        record = self.collect(capture=self.captured(), retired_source=True)
        self.assertEqual(record['evidence']['runtime_evidence'], 'signed_capture_retired_source')
        self.assertEqual(record['evidence']['source_retirement']['statefulset_uid'], 'retired-sts')
        self.assertEqual(record['postgres_system_id'], 'system-id')

    def test_retired_source_requires_capture_and_explicit_mode(self):
        self.retire()
        with self.assertRaisesRegex(ValueError, 'requires signed capture'):
            self.collect(retired_source=True)
        with self.assertRaises(KeyError):
            self.collect(capture=self.captured())  # no automatic fallback on missing source

    def test_retirement_must_be_reconciled_without_pods(self):
        self.retire()
        sts = self.objects['statefulset', 'tn10-canonical-standby', 'graph-node']
        for section, key, value in [('spec', 'replicas', 1), ('status', 'replicas', 1),
                                    ('status', 'observedGeneration', 3),
                                    ('spec', 'selector', {'matchLabels': {'app': 'other'}})]:
            with self.subTest(section=section, key=key):
                original = copy.deepcopy(sts[section][key]); sts[section][key] = value
                with self.assertRaises(ValueError):
                    self.collect(capture=self.captured(), retired_source=True)
                sts[section][key] = original
        self.retired_pods = [{'metadata': {'deletionTimestamp': 'now'}}]
        with self.assertRaisesRegex(ValueError, 'pods still present'):
            self.collect(capture=self.captured(), retired_source=True)

    def test_retired_source_rejects_bad_history(self):
        self.retire()
        for section, key, value in [('postgres', 'system_id', 'other'), ('postgres', 'replica', False),
                                    ('postgres', 'replay_lsn', '1/AC'),
                                    ('postgres', 'started', '2026-11-28T20:00:00Z'),
                                    ('snapshot', 'SnapshotId', 'other')]:
            with self.subTest(key=key):
                capture = self.captured(); capture['record']['capture'][section][key] = value
                with self.assertRaises(ValueError):
                    self.collect(capture=capture, retired_source=True)
        capture = self.captured(); capture['record']['capture']['observed_at'] = '2026-11-20T18:00:00Z'
        with self.assertRaises(ValueError):
            self.collect(capture=capture, retired_source=True)

    def test_retired_source_cannot_bypass_clone_security(self):
        self.retire()
        with self.assertRaisesRegex(ValueError, 'compatibility'):
            self.collect(compatibility=1, capture=self.captured(), retired_source=True)
        self.instance['SecurityGroups'].append({'GroupId': 'unexpected'})
        with self.assertRaisesRegex(ValueError, 'unreviewed node'):
            self.collect(capture=self.captured(), retired_source=True)
        self.instance['SecurityGroups'].pop(); self.volume['Attachments'] = []
        with self.assertRaisesRegex(ValueError, 'not attached'):
            self.collect(capture=self.captured(), retired_source=True)


class CaptureSignature(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        root = Path(self.directory.name)
        self.key, self.pub, self.record, self.sig = (root / n for n in ('key', 'pub', 'record', 'sig'))
        subprocess.run(['openssl', 'genpkey', '-algorithm', 'ED25519', '-out', str(self.key)], check=True, capture_output=True)
        subprocess.run(['openssl', 'pkey', '-in', str(self.key), '-pubout', '-out', str(self.pub)], check=True, capture_output=True)
        self.patch = patch.object(attestor, 'TRUSTED_KEY', self.pub)
        self.patch.start()
        self.addCleanup(self.patch.stop)

    def sign(self, data=b'{"test":"original"}'):
        self.record.write_bytes(data)
        subprocess.run(['openssl', 'pkeyutl', '-sign', '-inkey', str(self.key), '-rawin', '-in', str(self.record), '-out', str(self.sig)], check=True, capture_output=True)

    def test_real_signature_verified(self):
        self.sign()
        self.assertEqual(attestor.load_capture(self.record, self.sig)['record'], {'test': 'original'})

    def test_changed_bytes_and_wrong_signature_rejected(self):
        self.sign()
        self.record.write_text('{"test":"changed"}')
        with self.assertRaisesRegex(ValueError, 'untrusted'):
            attestor.load_capture(self.record, self.sig)
        self.sign()
        self.sig.write_bytes(b'x' * 64)
        with self.assertRaisesRegex(ValueError, 'untrusted'):
            attestor.load_capture(self.record, self.sig)

    def test_duplicate_nonfinite_and_nonobject_json_rejected(self):
        for data in (b'{"x":1,"x":2}', b'{"x":NaN}', b'{"x":Infinity}', b'[]'):
            with self.subTest(data=data):
                self.sign(data)
                with self.assertRaises(ValueError):
                    attestor.load_capture(self.record, self.sig)

    def test_oversized_artifacts_and_symlinks_rejected(self):
        self.sign()
        self.record.write_bytes(b'x' * 65537)
        with self.assertRaisesRegex(ValueError, 'size'):
            attestor.load_capture(self.record, self.sig)
        self.sign()
        self.sig.write_bytes(b'x' * 65)
        with self.assertRaisesRegex(ValueError, 'size'):
            attestor.load_capture(self.record, self.sig)
        self.sign()
        link = self.record.with_name('link')
        link.symlink_to(self.record)
        with self.assertRaises(OSError):
            attestor.load_capture(link, self.sig)
        with self.assertRaisesRegex(ValueError, 'regular file'):
            attestor.read_regular(self.record.parent, 65536)

    def test_path_replacement_cannot_change_verified_or_parsed_bytes(self):
        self.sign()
        original_run = subprocess.run
        def replace_then_verify(*args, **kwargs):
            self.record.write_text('{"test":"replacement"}')
            self.sig.write_bytes(b'x' * 64)
            return original_run(*args, **kwargs)
        with patch.object(attestor.subprocess, 'run', side_effect=replace_then_verify):
            self.assertEqual(attestor.load_capture(self.record, self.sig)['record'], {'test': 'original'})


if __name__ == '__main__':
    unittest.main()
