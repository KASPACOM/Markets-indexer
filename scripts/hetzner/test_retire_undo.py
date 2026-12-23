"""Real PostgreSQL concurrency and rollback tests; creates disposable databases."""
import argparse
import contextlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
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
        self.c.execute('CREATE TABLE tiny_fixture(id integer PRIMARY KEY)')
        self.c.execute('SELECT shadow_v2.install_guards()')
        self.epoch,self.plan=self.fixture.begin([{'kind':'apply','evidence':{'unknown':'retain me'}}])
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(self.epoch,self.plan))
            self.c.execute('INSERT INTO blocks VALUES(%s,20,1000,true)',(test_worker_split.H1,))
            value='x'*100 if self._testMethodName=='test_multiple_batches_for_one_cursor_charge_pin_once' else 'semantic retained'
            if self._testMethodName.startswith('test_frontier_'): value='x'*256
            self.c.execute('INSERT INTO fixture VALUES(1,%s)',(value,))
            if self._testMethodName=='test_worker_deadline_stops_between_committed_batches':
                self.c.execute("INSERT INTO fixture SELECT n,repeat('x',100) FROM generate_series(2,300) n")
            if self._testMethodName=='test_tiny_semantic_page_advances_without_pin_or_deletion':
                self.c.execute('INSERT INTO tiny_fixture VALUES(1)')
            if self._testMethodName=='test_multiple_batches_for_one_cursor_charge_pin_once':
                self.c.execute("INSERT INTO fixture VALUES(2,repeat('x',100))")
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

    def prepare_frontier(self):
        # Block-only cleanup establishes a floor, leaving semantic rows behind.
        self.assertEqual(self.run_retirement()['retired'],1)
        self.c.execute('UPDATE shadow_v2.undo_retention SET scan_id=1000000')
        return retire_undo.frontier_cursor(self.c,self.key)

    def test_frontier_reclaims_at_full_budget_without_moving_global_scan(self):
        cursor=self.prepare_frontier()
        epoch=self.c.execute("SELECT shadow_v2.acquire('active')").fetchone()[0]
        plan=self.c.execute("SELECT shadow_v2.begin_canonical(%s,%s,%s,21,'[]')",
                            (epoch,test_worker_split.H1,bytes([3])*32)).fetchone()[0]
        before=self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone()[0]
        self.c.execute('UPDATE shadow_v2.control SET max_retained_bytes=retained_bytes')
        result=retire_undo.retire(self.c,self.key,semantic=True,apply=True,after_id=cursor)
        self.assertEqual(result['retired'],1)
        self.assertEqual(result['scan_source'],'frontier')
        self.assertEqual(self.c.execute('SELECT scan_id FROM shadow_v2.undo_retention').fetchone()[0],1000000)
        self.assertEqual(self.c.execute('SELECT active_plan,epoch,retained_bytes FROM shadow_v2.control').fetchone(),
                         (plan,epoch,before-result['reclaimed_bytes']))
        self.assertEqual(self.c.execute('SELECT value FROM fixture WHERE id=1').fetchone()[0],'x'*256)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.semantic_evidence_pins').fetchone()[0],1)

    def test_frontier_dry_run_changes_nothing(self):
        cursor=self.prepare_frontier()
        before=self.c.execute('SELECT * FROM shadow_v2.undo_retention').fetchall()
        budget=self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone()
        result=retire_undo.retire(self.c,self.key,semantic=True,after_id=cursor)
        self.assertEqual(result['eligible'],1)
        self.assertEqual(result['retired'],0)
        self.assertEqual(self.c.execute('SELECT * FROM shadow_v2.undo_retention').fetchall(),before)
        self.assertEqual(self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone(),budget)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.semantic_evidence_pins').fetchone()[0],0)

    def test_frontier_does_not_bypass_missing_bank(self):
        cursor=self.prepare_frontier()
        self.c.execute("DELETE FROM shadow_v2.bank_progress WHERE bank='b'")
        result=retire_undo.retire(self.c,self.key,semantic=True,apply=True,after_id=cursor)
        self.assertEqual(result['retired'],0)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo').fetchone()[0],1)
        self.assertEqual(self.c.execute('SELECT scan_id FROM shadow_v2.undo_retention').fetchone()[0],1000000)

    def test_frontier_empty_plan_starts_after_completion_end(self):
        cursor=self.prepare_frontier()
        retire_undo.retire(self.c,self.key,semantic=True,apply=True,after_id=cursor)
        end=self.c.execute('SELECT undo_end FROM shadow_v2.completions WHERE sequence=%s',(self.seq,)).fetchone()[0]
        self.c.execute("DELETE FROM shadow_v2.worker_watermarks WHERE worker LIKE 'undo_retention_frontier:%'")
        self.assertEqual(retire_undo.frontier_cursor(self.c,self.key),end)

    def test_frontier_without_retirement_floor_has_no_hint(self):
        self.assertIsNone(retire_undo.frontier_cursor(self.c,self.key))

    def test_frontier_cli_preserves_global_sweep_and_uses_priority_page(self):
        self.prepare_frontier()
        with patch.dict(os.environ,SHADOW_DATABASE_URL=os.environ['UNDO_BASE_SOURCE']):
            with patch.object(sys,'argv',['retire_undo.py','run','--base-key',self.key,
                                         '--semantic','--apply','--prioritize-frontier']):
                out=io.StringIO()
                with contextlib.redirect_stdout(out): retire_undo.main()
        rows=[json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual([r['scan_source'] for r in rows],['global','frontier'])
        self.assertEqual(rows[1]['retired'],1)
        # The empty global page wrapped normally; priority did not overwrite it.
        self.assertEqual(self.c.execute('SELECT scan_id FROM shadow_v2.undo_retention').fetchone()[0],0)

    def test_frontier_no_savings_progress_survives_next_invocation(self):
        # One tiny row costs more than its relevance pin. A later large row must
        # remain reachable on the next invocation even though the floor is unchanged.
        cursor=self.prepare_frontier()
        # Test-only extra rows, with normal guard accounting under a new active plan.
        epoch=self.c.execute("SELECT shadow_v2.acquire('large')").fetchone()[0]
        plan=self.c.execute("SELECT shadow_v2.begin_canonical(%s,%s,%s,21,%s)",
                            (epoch,test_worker_split.H1,bytes([3])*32,Jsonb([{'kind':'apply','evidence':{}}]))).fetchone()[0]
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
            self.c.execute('INSERT INTO tiny_fixture VALUES(9)')
            self.c.execute("INSERT INTO fixture VALUES(9,repeat('y',1024))")
            self.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)',(epoch,plan))
        self.fixture.finish(epoch,plan)
        self.c.execute("UPDATE shadow_v2.plans SET created_at=clock_timestamp()-interval '8 days' WHERE id=%s",(plan,))
        with self.c.transaction():
            self.c.execute('SET LOCAL session_replication_role=replica')
            self.c.execute("UPDATE shadow_v2.completions SET completed_at=clock_timestamp()-interval '8 days' WHERE plan_id=%s",(plan,))
        # Build/restore/register the new verified base; do not forge qualification.
        self.base=Path(self.temp.name)/'base2';self.receipt=Path(self.temp.name)/'receipt2.json'
        self.fixture.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.target)))
        self.fixture.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(self.target)))
        self.c.execute('UPDATE shadow_v2.bank_progress SET sequence=x.sequence,revision=x.revision,checkpoint_hash=x.target_hash,reorg_epoch=x.reorg_epoch FROM shadow_v2.completions x WHERE x.plan_id=%s',(plan,))
        m=split_snapshot.backup(argparse.Namespace(source_env='UNDO_BASE_SOURCE',output=str(self.base),decoder_revision='fixture'))
        split_snapshot.restore(argparse.Namespace(target_env='UNDO_BASE_TARGET',input=str(self.base),decoder_revision='fixture',instance_id=m['state']['identity']['instance_id'],receipt=str(self.receipt)))
        key=retire_undo.register(self.c,self.base,self.receipt)
        tiny=self.c.execute("SELECT id FROM shadow_v2.undo WHERE plan_id=%s AND table_name='tiny_fixture'",(plan,)).fetchone()[0]
        first=retire_undo.retire(self.c,key,limit=1,semantic=True,apply=True,after_id=tiny-1)
        self.assertEqual(first['skip_reason'],'pin_charge_exceeds_savings')
        self.assertEqual(first['reclaimed_bytes'],0)
        resumed=retire_undo.frontier_cursor(self.c,key)
        self.assertEqual(resumed,tiny)
        # Stop on the young next page without returning to the earlier no-saving prefix.
        self.c.execute('UPDATE shadow_v2.plans SET created_at=clock_timestamp() WHERE id=%s',(plan,))
        waiting=retire_undo.retire(self.c,key,limit=1,semantic=True,apply=True,after_id=resumed)
        self.assertTrue(waiting['priority_waiting_age'])
        self.assertEqual(waiting['next_scan_id'],tiny)
        self.assertEqual(retire_undo.frontier_cursor(self.c,key),tiny)
        self.c.execute("UPDATE shadow_v2.plans SET created_at=clock_timestamp()-interval '8 days' WHERE id=%s",(plan,))
        second=retire_undo.retire(self.c,key,limit=1,semantic=True,apply=True,after_id=resumed)
        self.assertEqual(second['retired'],1)
        self.assertGreater(second['reclaimed_bytes'],0)
        self.assertEqual(self.c.execute('SELECT scan_id FROM shadow_v2.undo_retention').fetchone()[0],1000000)

    def test_frontier_rejects_explicit_single_batch_before_connecting(self):
        with patch.object(sys,'argv',['retire_undo.py','run','--base-key','unused',
                                     '--batches','1','--prioritize-frontier']), patch.object(retire_undo.psycopg,'connect') as connect:
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                retire_undo.main()
            self.assertEqual(error.exception.code,2)
            connect.assert_not_called()

    def test_frontier_no_hint_stops_after_empty_global_page(self):
        self.c.execute('UPDATE shadow_v2.undo_retention SET scan_id=1000000')
        with patch.dict(os.environ,SHADOW_DATABASE_URL=os.environ['UNDO_BASE_SOURCE']):
            with patch.object(sys,'argv',['retire_undo.py','run','--base-key',self.key,
                                         '--apply','--batches','64','--prioritize-frontier']):
                out=io.StringIO()
                with contextlib.redirect_stdout(out): retire_undo.main()
        self.assertEqual(len(out.getvalue().splitlines()),1)

    def test_frontier_hint_timeout_does_not_stop_global_retirement(self):
        with patch.dict(os.environ,SHADOW_DATABASE_URL=os.environ['UNDO_BASE_SOURCE']):
            with patch.object(sys,'argv',['retire_undo.py','run','--base-key',self.key,
                                         '--apply','--batches','2','--prioritize-frontier']):
                out=io.StringIO()
                with patch.object(retire_undo,'frontier_cursor',side_effect=psycopg.errors.QueryCanceled('hint timeout')):
                    with contextlib.redirect_stdout(out): retire_undo.main()
        rows=[json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual(rows[0]['status'],'priority_unavailable')
        self.assertEqual(rows[1]['scan_source'],'global')
        self.assertEqual(rows[1]['retired'],1)

    def test_frontier_deadline_stops_between_alternating_committed_pages(self):
        self.prepare_frontier()
        argv=['retire_undo.py','run','--base-key',self.key,'--semantic','--apply',
              '--batches','64','--prioritize-frontier']
        with patch.object(sys,'argv',argv), patch.dict(os.environ,SHADOW_DATABASE_URL=os.environ['UNDO_BASE_SOURCE']):
            out=io.StringIO()
            with contextlib.redirect_stdout(out), patch('retire_undo.time.monotonic',side_effect=[0,0,0,11]):
                retire_undo.main()
        rows=[json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual([r['scan_source'] for r in rows],['global','frontier'])
        self.assertEqual(rows[1]['retired'],1)

    def test_frontier_pauses_at_young_page_without_skipping_global_sweep(self):
        cursor=self.prepare_frontier()
        self.c.execute('UPDATE shadow_v2.plans SET created_at=clock_timestamp() WHERE id=%s',(self.plan,))
        result=retire_undo.retire(self.c,self.key,semantic=True,apply=True,after_id=cursor)
        self.assertEqual(result['retired'],0)
        self.assertTrue(result['priority_waiting_age'])
        self.assertEqual(result['next_scan_id'],cursor)
        self.assertEqual(self.c.execute('SELECT scan_id FROM shadow_v2.undo_retention').fetchone()[0],1000000)
        self.assertEqual(retire_undo.frontier_cursor(self.c,self.key),cursor)
        # Once the same page ages, the priority lane revisits and retires it.
        self.c.execute("UPDATE shadow_v2.plans SET created_at=clock_timestamp()-interval '8 days' WHERE id=%s",(self.plan,))
        result=retire_undo.retire(self.c,self.key,semantic=True,apply=True,
                                 after_id=retire_undo.frontier_cursor(self.c,self.key))
        self.assertEqual(result['retired'],1)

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

    def test_registration_rechecks_utxo_copy_after_successful_restore(self):
        # A restore receipt predates registration. A subsequently damaged UTXO
        # export must not become a new registered base that can authorize deletion.
        self.c.execute('DELETE FROM shadow_v2.recovery_bases')
        with (self.base/'active-utxos.copy').open('ab') as out: out.write(b'changed')
        with self.assertRaisesRegex(ValueError,'UTXO snapshot changed'):
            retire_undo.register(self.c,self.base,self.receipt)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.recovery_bases').fetchone(),(0,))

    def test_artifact_sync_failure_cannot_register_a_recovery_base(self):
        self.c.execute('DELETE FROM shadow_v2.recovery_bases')
        with patch('retire_undo.os.fsync',side_effect=OSError('injected artifact sync failure')):
            with self.assertRaisesRegex(OSError,'artifact sync failure'):
                retire_undo.register(self.c,self.base,self.receipt)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.recovery_bases').fetchone(),(0,))

    def test_semantic_worker_emits_json_after_committing_cleanup(self):
        output=io.StringIO()
        argv=['retire_undo.py','run','--base-key',self.key,'--semantic','--apply','--batches','64']
        with patch.object(sys,'argv',argv), patch.dict(os.environ,{'SHADOW_DATABASE_URL':os.environ['UNDO_BASE_SOURCE']}), contextlib.redirect_stdout(output):
            retire_undo.main()
        result=json.loads(output.getvalue())
        self.assertEqual(result['status'],'applied')
        self.assertEqual(result['retired'],2)
        self.assertIsInstance(result['pin_bytes'],int)
        self.assertIsInstance(result['reclaimed_bytes'],int)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo').fetchone(),(0,))

    def test_worker_deadline_stops_between_committed_batches(self):
        output=io.StringIO()
        argv=['retire_undo.py','run','--base-key',self.key,'--semantic','--apply','--batches','64']
        with patch.object(sys,'argv',argv), patch.dict(os.environ,{'SHADOW_DATABASE_URL':os.environ['UNDO_BASE_SOURCE']}), contextlib.redirect_stdout(output), patch('retire_undo.time.monotonic',side_effect=[0,0,11]):
            retire_undo.main()
        reports=[json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual(len(reports),1)
        self.assertEqual(reports[0]['retired'],128)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo').fetchone(),(173,))
        # An excessive invocation allowance is rejected before more cleanup.
        argv[-1]='65'
        with patch.object(sys,'argv',argv), patch.dict(os.environ,{'SHADOW_DATABASE_URL':os.environ['UNDO_BASE_SOURCE']}):
            with self.assertRaisesRegex(ValueError,'batches must be 1..64'):
                retire_undo.main()
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo').fetchone(),(173,))

    def test_dry_run_changes_neither_cursor_nor_budget(self):
        before=self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone()
        result=retire_undo.retire(self.c,self.key)
        self.assertEqual(result['eligible'],1);self.assertEqual(result['retired'],0)
        self.assertEqual(self.c.execute('SELECT scan_id FROM shadow_v2.undo_retention').fetchone(),(0,))
        self.assertEqual(self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone(),before)

    def test_existing_control_reader_can_read_floor_but_cannot_mutate_it(self):
        role='floor_reader_'+uuid.uuid4().hex
        self.fixture.admin.execute(sql.SQL('CREATE ROLE {}').format(sql.Identifier(role)))
        def cleanup_role():
            self.c.execute(sql.SQL('DROP OWNED BY {}').format(sql.Identifier(role)))
            self.fixture.admin.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))
        self.addCleanup(cleanup_role)
        self.c.execute(sql.SQL('GRANT USAGE ON SCHEMA shadow_v2 TO {}').format(sql.Identifier(role)))
        self.c.execute(sql.SQL('GRANT SELECT ON shadow_v2.control TO {}').format(sql.Identifier(role)))
        self.c.execute(Path(__file__).with_name('undo_retention.sql').read_text())
        with self.c.transaction():
            self.c.execute(sql.SQL('SET LOCAL ROLE {}').format(sql.Identifier(role)))
            self.assertEqual(self.c.execute('SELECT floor_sequence FROM shadow_v2.undo_retention').fetchone(),(0,))
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                with self.c.transaction(): self.c.execute('UPDATE shadow_v2.undo_retention SET floor_sequence=1')

    def test_restricted_bank_writer_uses_fenced_floor_without_control_write(self):
        role='bank_floor_'+uuid.uuid4().hex
        self.fixture.admin.execute(sql.SQL('CREATE ROLE {}').format(sql.Identifier(role)))
        def cleanup_role():
            self.c.execute(sql.SQL('DROP OWNED BY {}').format(sql.Identifier(role)))
            self.fixture.admin.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))
        self.addCleanup(cleanup_role)
        self.c.execute(sql.SQL('GRANT USAGE ON SCHEMA shadow_v2 TO {}').format(sql.Identifier(role)))
        self.c.execute(sql.SQL('GRANT SELECT ON shadow_v2.control TO {}').format(sql.Identifier(role)))
        self.c.execute(sql.SQL('GRANT SELECT,UPDATE ON shadow_v2.bank_progress TO {}').format(sql.Identifier(role)))
        self.c.execute(Path(__file__).with_name('undo_retention.sql').read_text())
        self.run_retirement()
        with self.c.transaction():
            self.c.execute(sql.SQL('SET LOCAL ROLE {}').format(sql.Identifier(role)))
            self.c.execute("UPDATE shadow_v2.bank_progress SET sequence=sequence WHERE bank='a'")
            with self.assertRaisesRegex(psycopg.Error,'recovery floor'):
                with self.c.transaction(): self.c.execute("UPDATE shadow_v2.bank_progress SET sequence=0 WHERE bank='a'")
            for statement in ('UPDATE shadow_v2.control SET ready=false', 'UPDATE shadow_v2.undo_retention SET floor_sequence=0'):
                with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                    with self.c.transaction(): self.c.execute(statement)
            self.assertFalse(self.c.execute("SELECT has_function_privilege(current_user,'shadow_v2.guard_bank_retention_floor()','EXECUTE')").fetchone()[0])
        # Publication may already hold serving while canonical completion holds
        # control. Its floor guard must not ask for control in the reverse order.
        with psycopg.connect(os.environ['UNDO_BASE_SOURCE']) as owner:
            owner.execute('SELECT 1 FROM shadow_v2.control FOR UPDATE')
            with self.c.transaction():
                self.c.execute("SET LOCAL lock_timeout='250ms'")
                self.c.execute('SELECT 1 FROM shadow_v2.serving FOR UPDATE')
                self.c.execute(sql.SQL('SET LOCAL ROLE {}').format(sql.Identifier(role)))
                self.c.execute("UPDATE shadow_v2.bank_progress SET sequence=sequence WHERE bank='a'")
        with psycopg.connect(os.environ['UNDO_BASE_SOURCE']) as owner:
            owner.execute('SELECT 1 FROM shadow_v2.undo_retention FOR UPDATE')
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                with self.c.transaction():
                    self.c.execute("SET LOCAL lock_timeout='250ms'")
                    self.c.execute(sql.SQL('SET LOCAL ROLE {}').format(sql.Identifier(role)))
                    self.c.execute("UPDATE shadow_v2.bank_progress SET sequence=sequence WHERE bank='a'")

    def wait_for_lock(self, pid, finished):
        deadline=time.monotonic()+2
        while time.monotonic()<deadline and not finished.is_set():
            if self.c.execute('SELECT cardinality(pg_blocking_pids(%s))>0',(pid,)).fetchone()[0]: return
            time.sleep(.005)
        self.fail('expected a blocked concurrent operation')

    def test_regression_committed_first_is_seen_before_retirement(self):
        result=[];finished=threading.Event()
        with psycopg.connect(os.environ['UNDO_BASE_SOURCE']) as ack, psycopg.connect(os.environ['UNDO_BASE_SOURCE'],autocommit=True) as worker:
            ack.execute("UPDATE shadow_v2.bank_progress SET sequence=0 WHERE bank='b'")
            def run():
                try: result.append(retire_undo.retire(worker,self.key,apply=True))
                except Exception as error: result.append(error)
                finally: finished.set()
            thread=threading.Thread(target=run);thread.start()
            try: self.wait_for_lock(worker.info.backend_pid,finished)
            finally: ack.commit();thread.join(3)
            self.assertFalse(thread.is_alive())
            # A bounded yield under scheduler delay is safe; retry after release.
            if isinstance(result[0],psycopg.errors.LockNotAvailable):
                result[0]=retire_undo.retire(worker,self.key,apply=True)
            self.assertIsInstance(result[0],dict)
            self.assertEqual(result[0]['retired'],0)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo').fetchone(),(2,))

    def test_retirement_committed_first_rejects_waiting_regression(self):
        result=[];finished=threading.Event()
        with psycopg.connect(os.environ['UNDO_BASE_SOURCE'],autocommit=True) as ack:
            def run():
                try:
                    with ack.transaction():
                        ack.execute("SET LOCAL lock_timeout='2s'")
                        ack.execute("UPDATE shadow_v2.bank_progress SET sequence=0 WHERE bank='b'")
                    result.append('unexpected success')
                except Exception as error: result.append(error)
                finally: finished.set()
            thread=None
            try:
                with self.c.transaction():
                    self.run_retirement()
                    thread=threading.Thread(target=run);thread.start()
                    self.wait_for_lock(ack.info.backend_pid,finished)
            finally:
                if thread is not None: thread.join(3)
            self.assertFalse(thread.is_alive())
            self.assertIsInstance(result[0],psycopg.Error)
            self.assertIn('recovery floor',str(result[0]))
        self.assertEqual(self.c.execute("SELECT sequence FROM shadow_v2.bank_progress WHERE bank='b'").fetchone(),(self.seq,))

    def test_semantic_retirement_preserves_relevance_and_charges_pins(self):
        epoch=self.c.execute("SELECT shadow_v2.acquire('active-semantic')").fetchone()[0]
        active=self.c.execute("SELECT shadow_v2.begin_canonical(%s,%s,%s,21,'[]')",(epoch,test_worker_split.H1,bytes([3])*32)).fetchone()[0]
        before=self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone()[0]
        self.c.execute('UPDATE shadow_v2.control SET max_retained_bytes=retained_bytes')
        result=retire_undo.retire(self.c,self.key,apply=True,semantic=True)
        self.assertEqual(result['retired'],2)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo').fetchone(),(0,))
        self.assertEqual(self.c.execute('SELECT plan_id,cursor FROM shadow_v2.semantic_evidence_pins').fetchall(),[(self.plan,0)])
        charged=self.c.execute('SELECT sum(logical_bytes) FROM shadow_v2.semantic_evidence_pins').fetchone()[0]
        self.assertEqual(result['pin_bytes'],charged)
        self.assertEqual(result['reclaimed_bytes'],result['deleted_undo_bytes']-charged)
        self.assertEqual(self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone(),(before-result['reclaimed_bytes'],))
        self.assertEqual(self.c.execute('SELECT active_plan,epoch FROM shadow_v2.control').fetchone(),(active,epoch))
        self.assertEqual(self.c.execute('SELECT value FROM fixture WHERE id=1').fetchone(),('semantic retained',))
        self.c.execute('CREATE TABLE covenant_actions(txid bytea); CREATE TABLE covenants(genesis_txid bytea); CREATE TABLE indexer_deferred_decodes(txid bytea,status text)')
        import classification_report
        report=classification_report.collect(self.c)
        self.assertEqual(report['categories'],{'relevant':1})
        self.assertEqual(report['retirable_records'],0)
        # A second pass neither inserts nor charges another pin.
        self.c.execute('UPDATE shadow_v2.undo_retention SET scan_id=0')
        self.assertEqual(retire_undo.retire(self.c,self.key,apply=True,semantic=True)['retired'],0)
        self.assertEqual(self.c.execute('SELECT sum(logical_bytes) FROM shadow_v2.semantic_evidence_pins').fetchone()[0],charged)

    def test_semantic_pin_is_required_and_immutable(self):
        self.c.execute('UPDATE shadow_v2.undo_retention SET floor_sequence=%s',(self.seq,))
        with self.c.transaction():
            self.c.execute("SELECT set_config('shadow_v2.retire_block_undo','on',true),set_config('shadow_v2.retire_semantic_undo','on',true),set_config('shadow_v2.retire_base',%s,true)",(self.key,))
            with self.assertRaisesRegex(psycopg.Error,'permanent relevance pin'):
                with self.c.transaction(): self.c.execute("DELETE FROM shadow_v2.undo WHERE table_name='fixture'")
        retire_undo.retire(self.c,self.key,apply=True,semantic=True)
        for statement in ('DELETE FROM shadow_v2.semantic_evidence_pins','UPDATE shadow_v2.semantic_evidence_pins SET cursor=1'):
            with self.assertRaisesRegex(psycopg.Error,'append only'): self.c.execute(statement)
        with self.assertRaises(psycopg.Error): self.c.execute('DELETE FROM shadow_v2.steps')

    def test_semantic_pin_and_deletion_rollback_together(self):
        self.c.execute("CREATE FUNCTION reject_retirement_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected audit failure'; END $$; CREATE TRIGGER reject_retirement_audit BEFORE INSERT ON shadow_v2.undo_retirement_batches FOR EACH ROW EXECUTE FUNCTION reject_retirement_audit();")
        before=self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone()
        with self.assertRaisesRegex(psycopg.Error,'injected audit failure'):
            retire_undo.retire(self.c,self.key,apply=True,semantic=True)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo').fetchone(),(2,))
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.semantic_evidence_pins').fetchone(),(0,))
        self.assertEqual(self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone(),before)

    def test_tiny_semantic_page_advances_without_pin_or_deletion(self):
        # A tiny old semantic row costs less than its permanent pin. Skip it,
        # preserving data and allowing the next bounded page to be inspected.
        row=self.c.execute("SELECT id FROM shadow_v2.undo WHERE table_name='tiny_fixture'").fetchone()[0]
        self.c.execute('UPDATE shadow_v2.undo_retention SET scan_id=%s',(row-1,))
        before=self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone()
        result=retire_undo.retire(self.c,self.key,apply=True,semantic=True,limit=1)
        self.assertEqual(result['skip_reason'],'pin_charge_exceeds_savings')
        self.assertEqual(result['retired'],0)
        self.assertEqual(self.c.execute('SELECT scan_id FROM shadow_v2.undo_retention').fetchone(),(row,))
        self.assertEqual(self.c.execute('SELECT retained_bytes FROM shadow_v2.control').fetchone(),before)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.semantic_evidence_pins').fetchone(),(0,))

    def test_multiple_batches_for_one_cursor_charge_pin_once(self):
        results=[retire_undo.retire(self.c,self.key,apply=True,semantic=True,limit=1) for _ in range(3)]
        self.assertEqual([r['retired'] for r in results],[1,1,1])
        self.assertEqual(sum(r['pin_bytes']>0 for r in results),1)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.semantic_evidence_pins').fetchone(),(1,))

    def test_semantic_pin_survives_source_unavailable_restore(self):
        retire_undo.retire(self.c,self.key,apply=True,semantic=True)
        base=Path(self.temp.name)/'after-retirement'
        manifest=split_snapshot.backup(argparse.Namespace(source_env='UNDO_BASE_SOURCE',output=str(base),decoder_revision='fixture'))
        target='pin_restore_'+uuid.uuid4().hex
        self.fixture.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(target)))
        self.addCleanup(lambda:self.fixture.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(target))))
        os.environ['PIN_RESTORE_TARGET']=make_conninfo(self.fixture.dsn,dbname=target)
        split_snapshot.restore(argparse.Namespace(target_env='PIN_RESTORE_TARGET',input=str(base),decoder_revision='fixture',instance_id=manifest['state']['identity']['instance_id'],receipt=str(Path(self.temp.name)/'pin-receipt.json')))
        with psycopg.connect(os.environ['PIN_RESTORE_TARGET']) as restored:
            self.assertEqual(restored.execute('SELECT plan_id,cursor FROM shadow_v2.semantic_evidence_pins').fetchall(),[(self.plan,0)])
            self.assertEqual(restored.execute('SELECT count(*) FROM shadow_v2.steps').fetchone(),(1,))
            self.assertEqual(restored.execute('SELECT count(*) FROM shadow_v2.undo').fetchone(),(0,))


@unittest.skipUnless(os.environ.get('SHADOW_TEST_ADMIN_DSN'),'requires disposable PostgreSQL')
class SemanticBankReplay(unittest.TestCase):
    def test_consumed_semantic_undo_can_retire_before_reorg_and_both_bank_replay(self):
        import test_serving_retry
        fixture=test_serving_retry.ServingRetry('runTest');fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.c.execute('ALTER TABLE covenant_utxos ADD COLUMN vout int DEFAULT 0')
        for env in fixture.keys[1:]:
            with psycopg.connect(os.environ[env],autocommit=True) as bank:
                bank.execute('ALTER TABLE covenant_utxos ADD COLUMN vout int DEFAULT 0')
        for value in ('first semantic state long enough for net reclamation','second semantic state'):
            fixture.complete(value)
            with patch.object(serving.subprocess,'run'):
                self.assertTrue(fixture.build())
        fixture.c.execute("UPDATE shadow_v2.control SET seed_manifest=jsonb_build_object('decoder_revision','fixture','source_identity',jsonb_build_object('decoder_revision','fixture'))")
        fixture.c.execute("UPDATE shadow_v2.plans SET created_at=clock_timestamp()-interval '8 days' WHERE id=(SELECT plan_id FROM shadow_v2.completions WHERE sequence=1)")
        with fixture.c.transaction():
            fixture.c.execute('SET LOCAL session_replication_role=replica')
            fixture.c.execute("UPDATE shadow_v2.completions SET completed_at=clock_timestamp()-interval '8 days' WHERE sequence=1")
        fixture.c.execute(Path(__file__).with_name('undo_retention.sql').read_text())
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        base=Path(temp.name)/'base';receipt=Path(temp.name)/'receipt.json'
        manifest=split_snapshot.backup(argparse.Namespace(source_env=fixture.keys[0],output=str(base),decoder_revision='fixture'))
        name='semantic_replay_restore_'+uuid.uuid4().hex
        fixture.fixture.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
        self.addCleanup(lambda:fixture.fixture.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name))))
        os.environ['SEMANTIC_REPLAY_TARGET']=make_conninfo(fixture.fixture.dsn,dbname=name)
        split_snapshot.restore(argparse.Namespace(target_env='SEMANTIC_REPLAY_TARGET',input=str(base),decoder_revision='fixture',instance_id=manifest['state']['identity']['instance_id'],receipt=str(receipt)))
        key=retire_undo.register(fixture.c,base,receipt)
        result=retire_undo.retire(fixture.c,key,apply=True,semantic=True)
        self.assertGreater(result['retired'],0)
        self.assertEqual(result['floor_sequence'],1)
        for value,reorg in (('reorg after retirement',True),('new update after reorg',False)):
            fixture.complete(value,reorg=reorg)
            with patch.object(serving.subprocess,'run'):
                self.assertTrue(fixture.build())
            fixture.assert_bank_value(value)
        self.assertEqual(fixture.published()['sequence'],4)


if __name__=='__main__': unittest.main()
