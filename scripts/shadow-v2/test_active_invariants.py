"""Exact predicate parity and indexed lookup on disposable PostgreSQL databases."""
import itertools
import json
import os
from pathlib import Path
import unittest
import uuid
import psycopg
from psycopg.conninfo import make_conninfo

ROOT = Path(__file__).resolve().parents[2]
ORIGINAL = "SELECT EXISTS(SELECT 1 FROM covenant_utxos u JOIN blocks b ON b.hash=u.created_block WHERE u.status='active' AND (u.spent_block IS NOT NULL OR u.spent_by_txid IS NOT NULL OR NOT b.is_chain_block))"
QUERY = (ROOT / 'crates/tn12-indexer-db/src/queries/active_utxo_invariants.sql').read_text()
INDEXES = (ROOT / 'crates/tn12-indexer-db/shadow-migrations/022_active_utxo_invariant_indexes.sql').read_text()

@unittest.skipUnless(os.environ.get('SHADOW_TEST_ADMIN_DSN'), 'requires disposable PostgreSQL')
class ActiveInvariants(unittest.TestCase):
    def setUp(self):
        self.admin = psycopg.connect(os.environ['SHADOW_TEST_ADMIN_DSN'], autocommit=True)
        self.name = 'active_invariants_' + uuid.uuid4().hex[:12]
        self.admin.execute('CREATE DATABASE ' + self.name)
        self.c = psycopg.connect(make_conninfo(os.environ['SHADOW_TEST_ADMIN_DSN'], dbname=self.name), autocommit=True)
        self.c.execute("CREATE TABLE blocks(hash bytea PRIMARY KEY,is_chain_block boolean); CREATE TABLE covenant_utxos(txid bytea PRIMARY KEY,created_block bytea,status text,spent_block bytea,spent_by_txid bytea)")
        self.c.execute(INDEXES)

    def tearDown(self):
        self.c.close()
        self.admin.execute('DROP DATABASE ' + self.name + ' WITH (FORCE)')
        self.admin.close()

    def scalar(self, query):
        return self.c.execute(query).fetchone()[0]

    def test_exact_parity_including_absent_blocks_and_null_flags(self):
        self.c.execute("INSERT INTO blocks VALUES('b',true); INSERT INTO covenant_utxos VALUES('t','b','active',NULL,NULL)")
        for status, spent, spender, chain in itertools.product(['active', 'spent'], [None, b'x'], [None, b'x'], [True, False, None, 'missing']):
            with self.subTest(status=status, spent=spent, spender=spender, chain=chain):
                self.c.execute('UPDATE blocks SET is_chain_block=%s', (None if chain == 'missing' else chain,))
                self.c.execute('UPDATE covenant_utxos SET status=%s,spent_block=%s,spent_by_txid=%s,created_block=%s', (status, spent, spender, b'z' if chain == 'missing' else b'b'))
                self.assertEqual(self.scalar(QUERY), self.scalar(ORIGINAL))

    def test_indexes_follow_spend_and_reorg_rollback(self):
        self.c.execute("INSERT INTO blocks VALUES('b',true); INSERT INTO covenant_utxos VALUES('t','b','active',NULL,NULL)")
        self.assertFalse(self.scalar(QUERY))
        self.c.execute('BEGIN')
        self.c.execute('UPDATE blocks SET is_chain_block=false')
        self.assertTrue(self.scalar(QUERY))
        self.c.execute('ROLLBACK')
        self.assertFalse(self.scalar(QUERY))
        self.c.execute("UPDATE covenant_utxos SET spent_by_txid='x'")
        self.assertTrue(self.scalar(QUERY))
        self.c.execute("UPDATE covenant_utxos SET status='spent'")
        self.assertFalse(self.scalar(QUERY))
        self.c.execute("UPDATE covenant_utxos SET status='active',spent_by_txid=NULL")
        self.assertFalse(self.scalar(QUERY))
        self.c.execute(INDEXES)  # Idempotent migration does not change results.
        self.assertFalse(self.scalar(QUERY))

    def test_half_million_valid_outputs_use_violation_indexes(self):
        self.c.execute("INSERT INTO blocks SELECT decode(lpad(to_hex(n),64,'0'),'hex'),true FROM generate_series(1,100000)n")
        self.c.execute("INSERT INTO covenant_utxos SELECT decode(lpad(to_hex(n),64,'0'),'hex'),decode(lpad(to_hex(1+(n%100000)),64,'0'),'hex'),'active',NULL,NULL FROM generate_series(1,500000)n")
        self.c.execute('ANALYZE')
        plan = self.scalar('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + QUERY)
        encoded = json.dumps(plan)
        self.assertIn('covenant_utxos_inconsistent_active_spend_idx', encoded)
        self.assertIn('blocks_noncanonical_hash_idx', encoded)
        self.assertFalse(self.scalar(QUERY))
        self.assertEqual(self.scalar(QUERY), self.scalar(ORIGINAL))
        self.assertEqual(self.scalar('SELECT count(*) FROM covenant_utxos'), 500000)

if __name__ == '__main__':
    unittest.main()
