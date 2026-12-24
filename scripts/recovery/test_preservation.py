import copy
import contextlib
import importlib.util
import io
import json
import pathlib
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('preservation', pathlib.Path(__file__).with_name('preservation.py'))
preservation = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(preservation)


def output(amount='100', status='active'):
    return {'kind': 'output', 'data': {'txid': '11' * 32, 'vout': 0,
            'covenantId': '22' * 32, 'amount': amount, 'scriptPublicKey': 'aa20' + '33' * 32 + '87',
            'address': 'kaspatest:example', 'status': status, 'state': {'amount': '5'}}}


def source(rows, name='canonical'):
    counts = {'kind': 'counts', 'data': {'activeOutputs': sum(r['kind'] == 'output' for r in rows),
              'tokenSummaries': sum(r['kind'] == 'token' for r in rows),
              'openOrders': sum(r['kind'] == 'order' and r['data']['status'] == 'open' for r in rows)}}
    return {'source': name, 'rows': [{'kind': 'observation', 'data': {'database': name,
            'observedAt': '2026-12-23T00:00:00Z', 'repeatableRead': True}}, counts, *rows,
            {'kind': 'complete', 'data': {'rows': len(rows) + 1}}]}


class PreservationTests(unittest.TestCase):
    def test_explicit_foreign_network_is_rejected_in_otherwise_valid_sources(self):
        for network in ('mainnet', 'testnet-12', True):
            with self.subTest(network=network):
                framed = source([{'kind': 'identity', 'data': {'network': network}}])
                with self.assertRaisesRegex(ValueError, 'network'):
                    preservation.inventory([framed], {'collections': {}})

    def test_network_identity_is_retained_and_unknown_sources_stay_unknown(self):
        identity = {'network': 'testnet-10', 'instance_id': 'source-instance'}
        result = preservation.inventory([source([{'kind': 'identity', 'data': identity}]),
            source([], 'serving')], {'collections': {}})
        self.assertEqual(result['targetNetwork'], 'testnet-10')
        self.assertIsNone(result['network'])
        self.assertEqual(result['observations'][0]['observedNetwork'], 'testnet-10')
        self.assertEqual(result['observations'][0]['identityEvidence'][0]['data'], identity)
        self.assertIsNone(result['observations'][1]['observedNetwork'])

    def test_conflicting_header_and_backend_networks_are_rejected(self):
        framed = source([{'kind': 'identity', 'data': {'network': 'testnet-10'}}])
        framed['rows'][0]['data']['network'] = 'mainnet'
        with self.assertRaisesRegex(ValueError, 'network'):
            preservation.inventory([framed], {'collections': {}})
        for row in ({'network': 'testnet-12'}, {'tokenIdentity': {'networkId': 'mainnet'}}):
            with self.subTest(row=row), self.assertRaisesRegex(ValueError, 'network'):
                preservation.inventory([source([])], {'collections': {'archived': [row]}})

    def test_inventory_never_upgrades_indexed_state_to_live_verification(self):
        result = preservation.inventory([source([output()])], {'collections': {}})
        self.assertFalse(result['coverage']['currentStateComplete'])
        self.assertFalse(result['coverage']['historyComplete'])
        self.assertFalse(result['liveImportAllowed'])
        self.assertIsNone(result['anchor'])
        self.assertEqual(result['assets'][0]['disposition'], 'needs-verification')
        self.assertFalse(result['assets'][0]['dependencyClosureVerified'])

    def test_nested_network_conflicts_cannot_inherit_a_testnet_parent_label(self):
        for key in preservation.NETWORK_KEYS:
            row = {'network': 'testnet-10', 'payload': {'transactions': [
                {key: 'mainnet', 'outputs': [{'covenantIdHex': '44' * 32}]}]}}
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'network'):
                preservation.inventory([source([])], {'collections': {'fixture': [row]}})

    def test_nested_network_provenance_does_not_promote_unknown_siblings(self):
        row = {'rootId': '44' * 32, 'tokenIdentity': {
            'networkId': 'testnet-10', 'canonicalCovenantId': '55' * 32}}
        result = preservation.inventory([source([])], {'collections': {'fixture': [row]}})
        references = {a['covenantId']: a['backendReferences'][0] for a in result['assets']}
        self.assertIsNone(references['44' * 32]['observedNetwork'])
        self.assertEqual(references['55' * 32]['observedNetwork'], 'testnet-10')
        self.assertIsNone(result['network'])

    def test_nested_identity_inherits_only_its_ancestor_network(self):
        row = {'payload': {'network_id': 'testnet-10', 'outputs': [{'covenantIdHex': '66' * 32}]}}
        result = preservation.inventory([source([])], {'collections': {'fixture': [row]}})
        reference = result['assets'][0]['backendReferences'][0]
        self.assertEqual(reference['pointer'], '/payload/outputs/0/covenantIdHex')
        self.assertEqual(reference['observedNetwork'], 'testnet-10')

    def test_disagreeing_databases_retain_both_outpoint_observations(self):
        result = preservation.inventory([source([output()]), source([output('200')], 'serving-a')], {'collections': {}})
        asset = result['assets'][0]
        self.assertEqual(len(asset['outputs'][0]['observations']), 2)
        self.assertEqual(asset['outputs'][0]['conflictingFields'], ['amount'])
        self.assertEqual(asset['disposition'], 'conflicting-evidence')

    def test_missing_serving_output_does_not_prove_spent_or_zero(self):
        result = preservation.inventory([source([output()]), source([], 'serving-a')], {'collections': {}})
        asset = result['assets'][0]
        self.assertEqual(len(asset['outputs']), 1)
        self.assertEqual(asset['outputs'][0]['missingFromSources'], ['serving-a'])
        self.assertEqual(asset['disposition'], 'needs-verification')

    def test_integer_amount_is_exact_and_floats_are_rejected(self):
        result = preservation.inventory([source([output('9007199254740993')])], {'collections': {}})
        self.assertEqual(result['assets'][0]['outputs'][0]['observations'][0]['amount'], '9007199254740993')
        with self.assertRaises(ValueError):
            preservation.inventory([source([output(1.5)])], {'collections': {}})

    def test_backend_only_root_and_unregistered_token_are_included(self):
        backend = {'collections': {'fee_ticket_roots': [{'rootId': '44' * 32, 'utilityTokenId': '55' * 32}],
                                  'wrapper_lifecycle_jobs': [{'canonicalCovenantId': '66' * 32, 'status': 'pending'}]}}
        result = preservation.inventory([source([])], backend)
        self.assertEqual({a['covenantId'] for a in result['assets']}, {'44' * 32, '55' * 32, '66' * 32})
        self.assertTrue(all(a['disposition'] == 'needs-verification' for a in result['assets']))

    def test_backend_market_identity_arrays_are_included(self):
        result = preservation.inventory([source([])], {'collections': {'fee_ticket_roots': [
            {'rootId': '44' * 32, 'supportedMarketIds': ['55' * 32]}]}})
        self.assertEqual({a['covenantId'] for a in result['assets']}, {'44' * 32, '55' * 32})
        market = next(a for a in result['assets'] if a['covenantId'] == '55' * 32)
        self.assertEqual(market['backendReferences'][0]['pointer'], '/supportedMarketIds/0')

    def test_summary_only_wrapper_is_retained_as_unverified_dependency(self):
        for field, value in [('wrapperId', '88' * 32), ('wrapper_id', '\\x' + '88' * 32)]:
            with self.subTest(field=field):
                row = {'kind': 'token', 'data': {'tokenId': '77' * 32, field: value}}
                result = preservation.inventory([source([row])], {'collections': {}})
                assets = {a['covenantId']: a for a in result['assets']}
                self.assertEqual(set(assets), {'77' * 32, '88' * 32})
                token, wrapper = assets['77' * 32], assets['88' * 32]
                self.assertEqual(token['dependencyReferences'], wrapper['referencedBy'])
                self.assertEqual(wrapper['referencedBy'][0]['pointer'], '/' + field)
                self.assertEqual(wrapper['outputs'], [])
                self.assertEqual(wrapper['backendReferences'], [])
                self.assertFalse(wrapper['referencedBy'][0]['verified'])
                self.assertFalse(wrapper['dependencyClosureVerified'])
                self.assertFalse(result['coverage']['currentStateComplete'])

    def test_malformed_or_conflicting_wrapper_aliases_fail_closed(self):
        for fields in [{'wrapperId': 'bad'}, {'wrapper_id': '\\x' + '88' * 31},
                       {'wrapperId': True}, {'wrapperId': '88' * 32, 'wrapper_id': '\\x' + '99' * 32}]:
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                preservation.inventory([source([{'kind': 'token', 'data': {
                    'tokenId': '77' * 32, **fields}}])], {'collections': {}})

    def test_null_summary_wrapper_does_not_invent_dependency(self):
        result = preservation.inventory([source([{'kind': 'token', 'data': {
            'tokenId': '77' * 32, 'wrapperId': None, 'wrapper_id': None}}])], {'collections': {}})
        self.assertEqual(len(result['assets']), 1)
        self.assertEqual(result['assets'][0]['dependencyReferences'], [])

    def test_unknown_family_and_order_are_preserved(self):
        order = {'kind': 'order', 'data': {'tokenId': '77' * 32, 'status': 'open', 'txid': '88' * 32, 'vout': 1}}
        result = preservation.inventory([source([output(), order])], {'collections': {}})
        self.assertEqual(len(result['assets']), 2)
        self.assertEqual(result['summary']['indexedOpenOrderObservations'], 1)
        self.assertTrue(all(a['disposition'] != 'archive-only' for a in result['assets']))

    def test_rebound_covenant_is_a_conflict_on_both_families(self):
        other = output()
        other['data']['covenantId'] = '99' * 32
        result = preservation.inventory([source([output()]), source([other], 'serving-a')], {'collections': {}})
        self.assertEqual(len(result['assets']), 2)
        for asset in result['assets']:
            self.assertEqual(asset['disposition'], 'conflicting-evidence')
            self.assertIn('covenantId', asset['outputs'][0]['conflictingFields'])

    def test_duplicate_source_or_outpoint_fails(self):
        with self.assertRaises(ValueError):
            preservation.inventory([source([output()]), source([output()])], {'collections': {}})
        with self.assertRaises(ValueError):
            preservation.inventory([source([output(), output()])], {'collections': {}})

    def test_bad_identifier_and_bool_index_fail(self):
        for field, value in [('txid', 'bad'), ('vout', True), ('amount', '-1')]:
            row = output()
            row['data'][field] = value
            with self.assertRaises(ValueError):
                preservation.inventory([source([row])], {'collections': {}})

    def test_output_is_private_and_never_overwrites(self):
        import os
        previous = os.umask(0o022)
        self.addCleanup(os.umask, previous)
        with tempfile.TemporaryDirectory() as temporary:
            target = pathlib.Path(temporary) / 'bundle.json'
            preservation.write_private(target, {'x': 1})
            self.assertEqual(target.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(FileExistsError):
                preservation.write_private(target, {'x': 2})

    def test_truncated_or_unidentified_source_is_rejected(self):
        for rows in [[], [output()], [{'kind': 'observation', 'data': {}}]]:
            with self.assertRaises(ValueError):
                preservation.inventory([{'source': 'canonical', 'rows': rows}], {'collections': {}})

    def test_framed_source_requires_complete_repeatable_read_provenance(self):
        for field in ('database', 'observedAt', 'repeatableRead'):
            with self.subTest(field=field):
                framed = source([])
                del framed['rows'][0]['data'][field]
                with self.assertRaisesRegex(ValueError, 'dated repeatable-read provenance'):
                    preservation.inventory([framed], {'collections': {}})
        framed = source([])
        framed['rows'][0]['data']['repeatableRead'] = False
        with self.assertRaisesRegex(ValueError, 'dated repeatable-read provenance'):
            preservation.inventory([framed], {'collections': {}})

    def test_backend_envelope_above_document_budget_can_be_merged(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            database, backend, target = root / 'source.jsonl', root / 'backend.json', root / 'manifest.json'
            database.write_text(''.join(json.dumps(row) + '\n' for row in source([])['rows']))
            backend.write_text(json.dumps({'collections': {}}))
            real_stat = pathlib.Path.stat
            def observed_size(path, **kwargs):
                # The producer permits 128 MiB of documents plus envelope data.
                # Simulate the size without allocating a large test fixture.
                if path == backend:
                    return types.SimpleNamespace(st_size=128 * 1024 * 1024 + 1)
                return real_stat(path, **kwargs)
            with patch.object(pathlib.Path, 'stat', observed_size), patch.object(sys, 'argv', [
                'preservation.py', '--source', 'canonical=' + str(database),
                '--backend', str(backend), '--output', str(target)]), contextlib.redirect_stdout(io.StringIO()):
                preservation.main()
            self.assertFalse(json.loads(target.read_text())['liveImportAllowed'])

    def test_valid_json_with_missing_database_rows_is_rejected(self):
        data = source([output()])
        data['rows'][1]['data']['activeOutputs'] = 2
        with self.assertRaisesRegex(ValueError, 'record counts'):
            preservation.inventory([data], {'collections': {}})


if __name__ == '__main__':
    unittest.main()
