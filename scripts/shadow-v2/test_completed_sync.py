"""Run the API's exact completed-acceptance SQL against disposable PostgreSQL."""
import os
from pathlib import Path
import unittest
import uuid

import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parents[2]
SOURCE = (ROOT / 'crates/tn12-indexer-api/src/serving.rs').read_text()
QUERY = SOURCE.split('const COMPLETED_ACCEPTANCE: &str = r#"', 1)[1].split('"#;', 1)[0].replace('$1', '%s')
TXID, BLOCK = bytes([1]) * 32, bytes([2]) * 32


class CompletedSync(unittest.TestCase):
    def setUp(self):
        dsn = os.environ['SHADOW_TEST_ADMIN_DSN']
        self.admin = psycopg.connect(dsn, autocommit=True)
        self.name = 'completed_sync_' + uuid.uuid4().hex
        self.admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.name)))
        self.c = psycopg.connect(dsn, dbname=self.name, autocommit=True)
        self.addCleanup(self.cleanup)
        self.c.execute('''
            CREATE SCHEMA shadow_v2;
            CREATE TABLE shadow_v2.control(checkpoint_score bigint,direct_sync_verified boolean,direct_verified_epoch bigint,direct_verified_at timestamptz);
            INSERT INTO shadow_v2.control VALUES(100,true,0,clock_timestamp());
            CREATE TABLE shadow_v2.serving(bank text,generation bigint,reorg_epoch bigint,sequence bigint,ready boolean,invalidation_pending boolean,checkpoint_ms bigint);
            INSERT INTO shadow_v2.serving VALUES('a',7,0,7,true,false,0);
            CREATE TABLE shadow_v2.completions(plan_id bigint,sequence bigint);
            INSERT INTO shadow_v2.completions VALUES(1,1);
            CREATE TABLE blocks(hash bytea,blue_score bigint,is_chain_block boolean);
            CREATE TABLE shadow_v2.acceptance_events(plan_id bigint,cursor bigint,kind text,txid bytea,block_hash bytea);
            CREATE TABLE indexer_deferred_decodes(txid bytea,status text);
        ''')
        self.c.execute('INSERT INTO blocks VALUES(%s,10,true)', (BLOCK,))
        self.c.execute("INSERT INTO shadow_v2.acceptance_events VALUES(1,0,'accepted',%s,%s)", (TXID, BLOCK))

    def cleanup(self):
        self.c.close()
        self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.name)))
        self.admin.close()

    def proof(self):
        return self.c.execute(QUERY, (TXID,)).fetchone()

    def test_completed_receipt_does_not_require_fresh_global_history(self):
        # The former bank branch rejects this exact historical checkpoint.
        old = self.c.execute("SELECT ready AND checkpoint_ms BETWEEN (extract(epoch FROM clock_timestamp())*1000)::bigint-5000 AND (extract(epoch FROM clock_timestamp())*1000)::bigint+1000 FROM shadow_v2.serving").fetchone()[0]
        self.assertFalse(old)
        self.assertEqual(self.proof(), ('a', 7, 0, BLOCK))

    def test_no_proof_without_current_source_and_completed_bank_acceptance(self):
        cases = [
            ("UPDATE shadow_v2.control SET direct_verified_at=clock_timestamp()-interval '61 seconds'", "UPDATE shadow_v2.control SET direct_verified_at=clock_timestamp()"),
            ("UPDATE shadow_v2.control SET direct_verified_at=clock_timestamp()+interval '10 seconds'", "UPDATE shadow_v2.control SET direct_verified_at=clock_timestamp()"),
            ("UPDATE shadow_v2.control SET direct_sync_verified=false", "UPDATE shadow_v2.control SET direct_sync_verified=true"),
            ("UPDATE shadow_v2.serving SET reorg_epoch=1", "UPDATE shadow_v2.serving SET reorg_epoch=0"),
            ("UPDATE shadow_v2.serving SET invalidation_pending=true", "UPDATE shadow_v2.serving SET invalidation_pending=false"),
            ("UPDATE shadow_v2.serving SET ready=false", "UPDATE shadow_v2.serving SET ready=true"),
            ("UPDATE shadow_v2.serving SET sequence=0", "UPDATE shadow_v2.serving SET sequence=7"),
            ("UPDATE shadow_v2.control SET checkpoint_score=5", "UPDATE shadow_v2.control SET checkpoint_score=100"),
            ("UPDATE blocks SET is_chain_block=false", "UPDATE blocks SET is_chain_block=true"),
            ("DELETE FROM shadow_v2.completions", "INSERT INTO shadow_v2.completions VALUES(1,1)"),
        ]
        for invalid, restore in cases:
            with self.subTest(invalid=invalid):
                self.c.execute(invalid)
                self.assertIsNone(self.proof())
                self.c.execute(restore)
                self.assertIsNotNone(self.proof())

    def test_removed_reaccepted_or_pending_decode_never_returns_old_actions(self):
        self.c.execute("INSERT INTO shadow_v2.acceptance_events VALUES(2,0,'removed',NULL,%s)", (BLOCK,))
        self.assertIsNone(self.proof())
        self.c.execute('DELETE FROM shadow_v2.acceptance_events WHERE plan_id=2')
        self.c.execute("INSERT INTO shadow_v2.acceptance_events VALUES(2,0,'accepted',%s,%s)", (TXID, bytes([3])*32))
        self.assertIsNone(self.proof())
        self.c.execute('DELETE FROM shadow_v2.acceptance_events WHERE plan_id=2')
        self.c.execute("INSERT INTO indexer_deferred_decodes VALUES(%s,'pending')", (TXID,))
        self.assertIsNone(self.proof())


if __name__ == '__main__':
    unittest.main()
