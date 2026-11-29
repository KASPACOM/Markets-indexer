import copy
import json
import os
import time
import unittest
import uuid
from unittest.mock import patch

import supplement_clone_checkpoint as s

H, P = '01' * 32, '02' * 32


def fixture():
    header = {'blueScore': '10', 'daaScore': '20', 'timestamp': '1000',
              'parents': [{'parentHashes': [P]}], **{k: '03' * 32 for k in
              ('hashMerkleRoot', 'acceptedIdMerkleRoot', 'utxoCommitment', 'pruningPoint')}}
    return {'/info/network': {'networkName': 'kaspa-testnet-10'},
            '/virtual-chain?blueScoreGte=10&limit=10&resolveInputs=false': [{'hash': H, 'blue_score': 10, 'timestamp': 1000}],
            f'/blocks/{H}?includeTransactions=false': {'header': header,
                'verboseData': {'hash': H, 'blueScore': '10', 'isChainBlock': True, 'selectedParentHash': P}},
            f'/blocks/{P}?includeTransactions=false': {'header': {'blueScore': '9', 'timestamp': '900'},
                'verboseData': {'hash': P, 'blueScore': '9', 'isChainBlock': True}}}


class Evidence(unittest.TestCase):
    def test_exact_canonical_header_and_parent(self):
        with patch.object(s, 'fetch', side_effect=fixture().__getitem__):
            p = s.observe(10)
        self.assertEqual((p['hash'], p['score'], p['parent']['hash']), (H, 10, P))

    def test_wrong_network_missing_cursor_and_conflicting_header(self):
        cases = [('network', 'wrong'), ('page', []), ('page', [{'hash': H, 'blue_score': 11, 'timestamp': 1000}]),
                 ('hash', P), ('score', '11'), ('canonical', False), ('timestamp', '1001'), ('parent', H)]
        for mode, value in cases:
            with self.subTest(mode=mode, value=value):
                data = fixture()
                b = data[f'/blocks/{H}?includeTransactions=false']
                if mode == 'network': data['/info/network']['networkName'] = value
                elif mode == 'page': data['/virtual-chain?blueScoreGte=10&limit=10&resolveInputs=false'] = value
                elif mode == 'hash': b['verboseData']['hash'] = value
                elif mode == 'score': b['header']['blueScore'] = value
                elif mode == 'canonical': b['verboseData']['isChainBlock'] = value
                elif mode == 'timestamp': b['header']['timestamp'] = value
                else: b['verboseData']['selectedParentHash'] = value
                with patch.object(s, 'fetch', side_effect=data.__getitem__), self.assertRaises(ValueError):
                    s.observe(10)

    def test_bounded_canonical_page_and_parent(self):
        for mode in ('duplicate', 'outside', 'parent_not_canonical', 'parent_score'):
            with self.subTest(mode=mode):
                data = fixture()
                rows = data['/virtual-chain?blueScoreGte=10&limit=10&resolveInputs=false']
                if mode == 'duplicate': rows.append(copy.deepcopy(rows[0]))
                elif mode == 'outside': rows[0]['blue_score'] = 20
                elif mode == 'parent_not_canonical': data[f'/blocks/{P}?includeTransactions=false']['verboseData']['isChainBlock'] = False
                else: data[f'/blocks/{P}?includeTransactions=false']['header']['blueScore'] = '8'
                with patch.object(s, 'fetch', side_effect=data.__getitem__), self.assertRaises(ValueError):
                    s.observe(10)

    def test_numbers_reject_boolean_negative_and_overflow(self):
        for n in (True, -1, '-1', 2**63, 1.5, 'NaN'):
            with self.subTest(n=n), self.assertRaises(ValueError): s.number(n)

    def test_changed_observations_never_open_mutation_connection(self):
        signed = {'format': 'markets-clone-attestation/1', 'account': s.attestor.ACCOUNT,
                  'observed_at': time.time(), 'identity': {'database': 'markets_v2_dev',
                  'network': 'testnet-10', 'genesis_hash': s.GENESIS},
                  'postgres_system_id': 'system', 'pod_uid': 'pod', 'evidence': {}}
        with patch.object(s.attestor, 'load_capture', return_value={'record': signed}), \
                patch.object(s.attestor, 'collect', return_value=signed), \
                patch.object(s.attestor, 'pg', return_value='{"blue_score":10}'), \
                patch.object(s, 'observe', side_effect=[{'hash': H}, {'hash': P}]), \
                patch.object(s.subprocess, 'run') as mutation, \
                patch.object(s.sys, 'argv', ['tool', '--attestation', 'record', '--signature', 'sig', '--apply']):
            with self.assertRaisesRegex(ValueError, 'evidence changed'): s.main()
            mutation.assert_not_called()


@unittest.skipUnless(os.environ.get('SHADOW_TEST_ADMIN_DSN'), 'requires disposable PostgreSQL fixture')
class AtomicImport(unittest.TestCase):
    def setUp(self):
        import psycopg
        from psycopg import sql
        self.pg, self.sql = psycopg, sql
        self.admin = psycopg.connect(os.environ['SHADOW_TEST_ADMIN_DSN'], autocommit=True)
        self.name = 'markets_v2_checkpoint_' + uuid.uuid4().hex
        self.admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.name)))
        self.c = psycopg.connect(os.environ['SHADOW_TEST_ADMIN_DSN'], dbname=self.name, autocommit=True)
        self.identity = {'database': self.name, 'instance_id': str(uuid.uuid4())}
        self.c.execute('CREATE SCHEMA seed_bootstrap; CREATE TABLE seed_bootstrap.identity(metadata jsonb); '
                       'CREATE TABLE indexer_state(key text PRIMARY KEY,value jsonb); '
                       'CREATE TABLE blocks(hash bytea PRIMARY KEY,blue_score bigint,daa_score bigint,parent_hashes bytea[],timestamp_ms bigint,is_chain_block bool,indexed_at_ms bigint)')
        self.c.execute('INSERT INTO seed_bootstrap.identity VALUES(%s)', (json.dumps(self.identity),))
        self.c.execute("INSERT INTO indexer_state VALUES('chain_wrpc_live_cursor','{\"blue_score\":10}')")
        self.c.execute('INSERT INTO blocks VALUES(%s,9,19,ARRAY[]::bytea[],900,true,900)', (bytes.fromhex(P),))
        with patch.object(s, 'fetch', side_effect=fixture().__getitem__): self.proof = s.observe(10)

    def tearDown(self):
        self.c.close()
        self.admin.execute(self.sql.SQL('DROP DATABASE {} WITH (FORCE)').format(self.sql.Identifier(self.name)))
        self.admin.close()

    def test_import_only_header_and_audit_preserves_cursor(self):
        self.c.execute(s.import_sql(self.identity, self.proof))
        self.assertEqual(self.c.execute('SELECT count(*) FROM blocks').fetchone()[0], 2)
        self.assertEqual(self.c.execute('SELECT count(*) FROM seed_bootstrap.checkpoint_supplements').fetchone()[0], 1)
        self.assertEqual(self.c.execute('SELECT value FROM indexer_state').fetchone()[0], {'blue_score': 10})
        self.assertEqual(self.c.execute('SELECT parent_hashes FROM blocks WHERE blue_score=10').fetchone()[0], [bytes.fromhex(P)])
        with self.assertRaises(self.pg.Error): self.c.execute(s.import_sql(self.identity, self.proof))
        self.c.execute('ROLLBACK')
        self.assertEqual(self.c.execute('SELECT count(*) FROM blocks').fetchone()[0], 2)

    def test_changed_preconditions_rollback_everything(self):
        for mode in ('cursor', 'parent', 'identity', 'adopted'):
            with self.subTest(mode=mode):
                # Stage a bad condition and the import in the same transaction;
                # both are rolled back on rejection, keeping each case independent.
                self.c.execute('BEGIN')
                if mode == 'cursor': self.c.execute("UPDATE indexer_state SET value='{\"blue_score\":11}'")
                elif mode == 'parent': self.c.execute('UPDATE blocks SET timestamp_ms=901')
                elif mode == 'identity': self.c.execute("UPDATE seed_bootstrap.identity SET metadata='{}'")
                else: self.c.execute('CREATE SCHEMA shadow_v2')
                with self.assertRaises(self.pg.Error):
                    self.c.execute(s.import_sql(self.identity, self.proof).removeprefix('BEGIN;'))
                self.c.execute('ROLLBACK')
                self.assertEqual(self.c.execute('SELECT count(*) FROM blocks').fetchone()[0], 1)
                self.assertIsNone(self.c.execute("SELECT to_regclass('seed_bootstrap.checkpoint_supplements')").fetchone()[0])

    def test_audit_write_failure_rolls_back_header(self):
        self.c.execute('CREATE TABLE seed_bootstrap.checkpoint_supplements(hash bytea PRIMARY KEY,evidence jsonb CHECK(false))')
        with self.assertRaises(self.pg.Error): self.c.execute(s.import_sql(self.identity, self.proof))
        self.c.execute('ROLLBACK')
        self.assertEqual(self.c.execute('SELECT count(*) FROM blocks').fetchone()[0], 1)


if __name__ == '__main__':
    unittest.main()
