"""Exercise live identity checks with bounded, authenticated API response fixtures."""
import base64
import copy
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import clone_provenance as provenance


class LiveTopology(unittest.TestCase):
    def setUp(self):
        self.attestation = {
            'pod_uid': 'pod-uid', 'identity': {'clone_volume': 'vol-clone'},
            'evidence': {'node_name': 'node', 'pvc_name': 'copy', 'pvc_uid': 'claim-uid',
                         'pv_name': 'copy-pv', 'pv_uid': 'volume-uid'},
        }
        self.objects = [
            {'metadata': {'uid': 'pod-uid'}, 'spec': {'nodeName': 'node', 'volumes': [
                {'persistentVolumeClaim': {'claimName': 'copy'}}]}},
            {'metadata': {'uid': 'claim-uid'}, 'spec': {'volumeName': 'copy-pv'}},
            {'metadata': {'uid': 'volume-uid'}, 'spec': {'claimRef': {'uid': 'claim-uid'},
                'csi': {'driver': 'ebs.csi.aws.com', 'volumeHandle': 'vol-clone'}}},
        ]
        self.claims = {'kubernetes.io': {'namespace': 'markets-indexer-dev',
                                       'pod': {'uid': 'pod-uid', 'name': 'markets-postgres-0'}}}

    def verify(self, objects=None, claims=None, projection=None, failure=None):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            encoded = base64.urlsafe_b64encode(json.dumps(claims or self.claims).encode()).decode().rstrip('=')
            token = 'header.' + encoded + '.signature'
            (directory / 'token').write_text(token)
            opener = Mock()
            opener.open.side_effect = failure or [io.BytesIO(json.dumps(v).encode()) for v in (objects or self.objects)]
            projection = projection or {'pod_uid': 'pod-uid', 'pod_name': 'markets-postgres-0',
                                        'namespace': 'markets-indexer-dev'}
            with patch.object(provenance, 'SERVICE_ACCOUNT', directory), \
                    patch.object(provenance, 'projected_value', side_effect=projection.__getitem__), \
                    patch.object(provenance.ssl, 'create_default_context'), \
                    patch.object(provenance, 'build_opener', return_value=opener):
                provenance.live_topology(self.attestation)
            for call in opener.open.call_args_list:
                self.assertEqual(call.args[0].get_header('Authorization'), 'Bearer ' + token)
                self.assertTrue(call.args[0].full_url.startswith('https://kubernetes.default.svc/api/v1/'))
                self.assertEqual(call.kwargs['timeout'], 5)
            return opener

    def test_bound_identity_and_complete_attachment_pass(self):
        opener = self.verify()
        self.assertEqual(opener.open.call_count, 3)

    def test_wrong_projected_pod_rejected_before_api(self):
        with self.assertRaisesRegex(ValueError, 'executing workload'):
            self.verify(projection={'pod_uid': 'other', 'pod_name': 'markets-postgres-0', 'namespace': 'markets-indexer-dev'})

    def test_token_bound_to_another_pod_rejected(self):
        claims = copy.deepcopy(self.claims)
        claims['kubernetes.io']['pod']['uid'] = 'other'
        with self.assertRaisesRegex(ValueError, 'bound service-account'):
            self.verify(claims=claims)

    def test_replaced_pod_claim_volume_or_attachment_rejected(self):
        changes = [(0, ('metadata', 'uid')), (0, ('spec', 'nodeName')),
                   (1, ('metadata', 'uid')), (1, ('spec', 'volumeName')),
                   (2, ('metadata', 'uid')), (2, ('spec', 'claimRef', 'uid')),
                   (2, ('spec', 'csi', 'driver')), (2, ('spec', 'csi', 'volumeHandle'))]
        for index, path in changes:
            with self.subTest(path=path, object=index):
                objects = copy.deepcopy(self.objects)
                target = objects[index]
                for component in path[:-1]:
                    target = target[component]
                target[path[-1]] = 'replacement'
                with self.assertRaisesRegex(ValueError, 'attachment differs'):
                    self.verify(objects=objects)

    def test_unmounted_claim_rejected(self):
        objects = copy.deepcopy(self.objects)
        objects[0]['spec']['volumes'] = []
        with self.assertRaisesRegex(ValueError, 'attachment differs'):
            self.verify(objects=objects)

    def test_api_denied_fails_closed(self):
        with self.assertRaisesRegex(PermissionError, 'forbidden'):
            self.verify(failure=PermissionError('forbidden'))

    def test_oversized_api_response_rejected(self):
        with self.assertRaisesRegex(ValueError, 'response exceeds'):
            self.verify(failure=[io.BytesIO(b' ' * (1024 * 1024 + 1))])

    def test_writable_identity_projection_rejected(self):
        with patch.object(provenance.os, 'statvfs', return_value=Mock(f_flag=0)):
            with self.assertRaisesRegex(ValueError, 'read-only'):
                provenance.projected_value('pod_uid')

    def test_projection_symlink_outside_mount_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            mount = base / 'projection'
            mount.mkdir()
            (base / 'forged').write_text('pod-uid')
            (mount / 'pod_uid').symlink_to(base / 'forged')
            with patch.object(provenance, 'IDENTITY_DIR', mount), \
                    patch.object(provenance.os, 'statvfs', return_value=Mock(f_flag=provenance.os.ST_RDONLY)):
                with self.assertRaisesRegex(ValueError, 'unprotected'):
                    provenance.projected_value('pod_uid')


if __name__ == '__main__':
    unittest.main()
