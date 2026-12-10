"""Coordination regressions on disposable PostgreSQL databases."""
import os
from pathlib import Path
import unittest
import uuid
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

ROOT=Path(__file__).resolve().parents[2]
M=ROOT/'crates/tn12-indexer-db/shadow-migrations'
class DirectSync(unittest.TestCase):
    def setUp(self):
        self.dsn=os.environ['SHADOW_TEST_ADMIN_DSN']
        self.name='direct_sync_'+uuid.uuid4().hex
        self.admin=psycopg.connect(self.dsn,autocommit=True)
        self.admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.name)))
        self.c=psycopg.connect(self.dsn,dbname=self.name,autocommit=True)
        for file in ['001_coordination.sql','003_tx_sync.sql','004_direct_sync.sql']:
            self.c.execute((M/file).read_text())
        self.c.execute("UPDATE shadow_v2.control SET checkpoint_hash=%s,checkpoint_score=0,source_validated=true,seed_manifest='{}'",(bytes(32),))
        self.epoch=self.c.execute("SELECT shadow_v2.acquire('test')").fetchone()[0]
        self.plan=self.c.execute("SELECT shadow_v2.begin_plan(%s,%s,%s,0,ARRAY['ingestor','projection'],'[]')",(self.epoch,bytes(32),bytes(32))).fetchone()[0]
    def tearDown(self):
        self.c.close()
        self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.name)))
        self.admin.close()
    def fence(self):
        self.c.execute('SELECT shadow_v2.fence(%s,%s)',(self.epoch,self.plan))
    def insert(self,n=1):
        self.c.execute("INSERT INTO shadow_v2.direct_sync(txid,block_hash,score,identity,decoder,plan_id) VALUES(%s,%s,100,%s,'test',%s)",(n.to_bytes(32,'big'),bytes([1])*32,Jsonb({}),self.plan))
    def test_metadata_requires_fence_and_survives_queue_expiry(self):
        with self.assertRaises(psycopg.Error):self.insert()
        with self.c.transaction():self.fence();self.insert()
        self.c.execute('SELECT shadow_v2.request_tx_sync(%s)',((1).to_bytes(32,'big'),))
        self.c.execute('DELETE FROM shadow_v2.tx_sync_requests')
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.direct_sync').fetchone()[0],1)
    def test_seal_rejects_late_metadata_changes(self):
        with self.c.transaction():self.fence();self.insert()
        for consumer in ['ingestor','projection']:
            self.c.execute('SELECT shadow_v2.consumer_done(%s,%s,%s)',(self.epoch,self.plan,consumer))
        self.c.execute('SELECT shadow_v2.publish(%s,%s,(SELECT revision FROM shadow_v2.control))',(self.epoch,self.plan))
        with self.assertRaisesRegex(psycopg.Error,'plan sealed'):
            with self.c.transaction():self.fence();self.insert(2)
    def test_ledger_bound_does_not_depend_on_request_queue(self):
        with self.c.transaction():
            self.fence()
            for n in range(1,129):self.insert(n)
        with self.assertRaisesRegex(psycopg.Error,'budget exceeded'):
            with self.c.transaction():self.fence();self.insert(129)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.direct_sync').fetchone()[0],128)
    def test_truncate_cannot_erase_reorg_obligations(self):
        with self.assertRaises(psycopg.Error):self.c.execute('TRUNCATE shadow_v2.direct_sync')
    def test_identity_cannot_change_after_insert(self):
        with self.c.transaction():self.fence();self.insert()
        with self.assertRaisesRegex(psycopg.Error,'immutable'):
            with self.c.transaction():
                self.fence()
                self.c.execute("UPDATE shadow_v2.direct_sync SET score=101")
        self.assertEqual(self.c.execute('SELECT score FROM shadow_v2.direct_sync').fetchone()[0],100)
    def test_upgrade_is_repeatable(self):
        self.c.execute((M/'004_direct_sync.sql').read_text())
        with self.c.transaction():self.fence();self.insert()
    def test_direct_evidence_is_not_unrelated_transport(self):
        import sys
        sys.path.insert(0,str(ROOT/'scripts/hetzner'))
        from retain import unrelated
        body={'version':0,'_direct_sync':True,'subnetwork_id':'00'*20,'payload':'', 'inputs':[{'previous_outpoint_script':'20'+'11'*32+'ac'}], 'outputs':[{'script_public_key':'20'+'22'*32+'ac'}]}
        self.assertFalse(unrelated(body))
        self.c.execute((ROOT/'scripts/hetzner/retention.sql').read_text())
        self.assertFalse(self.c.execute('SELECT shadow_v2.unrelated_transport(%s)',(Jsonb(body),)).fetchone()[0])

if __name__=='__main__':unittest.main()
