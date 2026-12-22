"""Real PostgreSQL concurrency and rollback tests; creates disposable databases."""
import argparse
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import uuid
from unittest.mock import patch
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
from psycopg.rows import dict_row
from psycopg.conninfo import make_conninfo
import retire_undo
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shadow-v2'))
import split_snapshot
import serving
import test_worker_split


@unittest.skipUnless(os.environ.get('SHADOW_TEST_ADMIN_DSN'),'requires disposable PostgreSQL')
class RetireUndo(unittest.TestCase):
    def setUp(self):
        self.fixture=test_worker_split.WorkerSplit('runTest');self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups);self.c=self.fixture.c
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.c.execute("UPDATE shadow_v2.control SET seed_manifest=jsonb_build_object('decoder_revision','fixture','source_identity',jsonb_build_object('decoder_revision','fixture'))")
        self.c.execute('CREATE TABLE covenant_utxos(txid bytea,vout int,status text,PRIMARY KEY(txid,vout))')
        self.c.execute('CREATE TABLE blocks(hash bytea PRIMARY KEY,blue_score bigint,timestamp_ms bigint,is_chain_block boolean)')
        self.c.execute('SELECT shadow_v2.install_guards()')
        self.epoch,self.plan=self.fixture.begin([{'kind':'apply','evidence':{'unknown':'retain me'}}])
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(self.epoch,self.plan))
            self.c.execute('INSERT INTO blocks VALUES(%s,20,1000,true)',(test_worker_split.H1,))
            self.c.execute("INSERT INTO fixture VALUES(1,'semantic retained')")
            self.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)',(self.epoch,self.plan))
        self.fixture.finish(self.epoch,self.plan)
        # Age fixture records, never live state. Triggers remain enabled for all tests.
        self.c.execute("UPDATE shadow_v2.plans SET created_at=clock_timestamp()-interval '8 days' WHERE id=%s",(self.plan,))
        with self.c.transaction():
            self.c.execute("SET LOCAL session_replication_role=replica")
            self.c.execute("UPDATE shadow_v2.completions SET completed_at=clock_timestamp()-interval '8 days'")
        self.seq=self.c.execute('SELECT sequence FROM shadow_v2.completions WHERE plan_id=%s',(self.plan,)).fetchone()[0]
        self.c.execute('UPDATE shadow_v2.bank_progress SET sequence=x.sequence,revision=x.revision,checkpoint_hash=x.target_hash,reorg_epoch=x.reorg_epoch FROM shadow_v2.completions x WHERE x.plan_id=%s',(self.plan,))
        self.c.execute(Path(__file__).with_name('undo_retention.sql').read_text())
        self.target='undo_restore_'+uuid.uuid4().hex
        self.fixture.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(self.target)))
        self.addCleanup(lambda:self.fixture.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.target))))
        os.environ['UNDO_BASE_SOURCE']=make_conninfo(self.fixture.dsn,dbname=self.fixture.name)
        os.environ['UNDO_BASE_TARGET']=make_conninfo(self.fixture.dsn,dbname=self.target)
        self.base=Path(self.temp.name)/'base';self.receipt=Path(self.temp.name)/'receipt.json'
        self.manifest=split_snapshot.backup(argparse.Namespace(source_env='UNDO_BASE_SOURCE',output=str(self.base),decoder_revision='fixture'))
        instance=self.manifest['state']['identity']['instance_id']
        split_snapshot.restore(argparse.Namespace(target_env='UNDO_BASE_TARGET',input=str(self.base),decoder_revision='fixture',instance_id=instance,receipt=str(self.receipt)))
        self.key=retire_undo.register(self.c,self.base,self.receipt)

    def run_retirement(self): return retire_undo.retire(self.c,self.key,apply=True)

    def test_completed_block_undo_reclaims_at_full_budget_with_active_plan(self):
        epoch=self.c.execute("SELECT shadow_v2.acquire('active')").fetchone()[0]
        plan=self.c.execute("SELECT shadow_v2.begin_canonical(%s,%s,%s,21,'[]')",(epoch,test_worker_split.H1,bytes([3])*32)).fetchone()[0]
        before=self.c.execute('SELECT retained_bytes,max_retained_bytes FROM shadow_v2.control').fetchone()
        self.c.execute('UPDATE shadow_v2.control SET max_retained_bytes=retained_bytes')
        result=self.run_retirement()
        self.assertEqual(result['retired'],1)
        after=self.c.execute('SELECT active_plan,epoch,owner_id,retained_bytes,max_retained_bytes FROM shadow_v2.control').fetchone()
        self.assertEqual(after,(plan,epoch,'active',before[0]-result['reclaimed_bytes'],before[0]))
        self.assertEqual(self.c.execute('SELECT table_name FROM shadow_v2.undo').fetchall(),[('fixture',)])
        self.assertEqual(self.c.execute('SELECT evidence FROM shadow_v2.steps WHERE plan_id=%s',(self.plan,)).fetchone()[0],{'unknown':'retain me'})
        self.assertEqual(self.c.execute('SELECT count(*) FROM blocks').fetchone()[0],1)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo_retirement_batches').fetchone()[0],1)

    def test_missing_or_lagging_bank_prevents_retirement(self):
        self.c.execute("UPDATE shadow_v2.bank_progress SET sequence=0 WHERE bank='b'")
        self.assertEqual(self.run_retirement()['retired'],0)
        self.c.execute('UPDATE shadow_v2.undo_retention SET scan_id=0')
        self.c.execute("DELETE FROM shadow_v2.bank_progress WHERE bank='b'")
        self.assertEqual(self.run_retirement()['retired'],0)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo').fetchone()[0],2)

    def test_accounting_error_rolls_back_floor_and_deletion(self):
        self.c.execute('UPDATE shadow_v2.control SET retained_bytes=0')
        with self.assertRaisesRegex(ValueError,'accounting mismatch'): self.run_retirement()
        self.assertEqual(self.c.execute('SELECT floor_sequence,scan_id,reclaimed_bytes FROM shadow_v2.undo_retention').fetchone(),(0,0,0))
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo').fetchone()[0],2)

    def test_database_guards_reject_semantic_and_unqualified_deletes(self):
        with self.assertRaises(psycopg.Error): self.c.execute('DELETE FROM shadow_v2.undo')
        with self.c.transaction():
            self.c.execute("SELECT set_config('shadow_v2.retire_block_undo','on',true),set_config('shadow_v2.retire_base',%s,true)",(self.key,))
            for table in ('blocks','fixture'):
                with self.assertRaises(psycopg.Error):
                    with self.c.transaction(): self.c.execute('DELETE FROM shadow_v2.undo WHERE table_name=%s',(table,))
            with self.assertRaises(psycopg.Error):
                with self.c.transaction(): self.c.execute('DELETE FROM shadow_v2.steps')

    def test_coordination_lock_yields_instead_of_waiting_for_active_writer(self):
        with psycopg.connect(os.environ['UNDO_BASE_SOURCE']) as other:
            other.execute('SELECT 1 FROM shadow_v2.control FOR UPDATE')
            with self.assertRaises(psycopg.errors.LockNotAvailable): self.run_retirement()
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo').fetchone()[0],2)

    def test_floor_rejects_bank_regression_and_direct_replay(self):
        self.run_retirement()
        with self.assertRaisesRegex(psycopg.Error,'recovery floor'):
            self.c.execute('UPDATE shadow_v2.bank_progress SET sequence=0')
        with psycopg.connect(os.environ['UNDO_BASE_SOURCE'],autocommit=True,row_factory=dict_row) as source:
            with self.assertRaisesRegex(ValueError,'recovery floor'): serving.require_retained_undo(source,0)
            serving.require_retained_undo(source,self.seq)

    def test_changed_local_artifact_blocks_worker(self):
        retire_undo.check_local_artifacts(self.c,self.key)
        with (self.base/'database.dump').open('ab') as out: out.write(b'changed')
        with self.assertRaisesRegex(ValueError,'artifact changed'): retire_undo.check_local_artifacts(self.c,self.key)
        with self.assertRaisesRegex(ValueError,'dump changed'): retire_undo.register(self.c,self.base,self.receipt)

    def test_dry_run_changes_neither_cursor_nor_budget(self):
        before=self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone()
        result=retire_undo.retire(self.c,self.key)
        self.assertEqual(result['eligible'],1);self.assertEqual(result['retired'],0)
        self.assertEqual(self.c.execute('SELECT scan_id FROM shadow_v2.undo_retention').fetchone(),(0,))
        self.assertEqual(self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone(),before)


if __name__=='__main__': unittest.main()
