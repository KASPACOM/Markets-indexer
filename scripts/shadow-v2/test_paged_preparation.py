"""Paged admission preserves immutable identity, fencing and rollback visibility."""
import unittest
import psycopg
from psycopg.types.json import Jsonb
from test_worker_split import WorkerSplit, ROOT, H0, H1

class PagedPreparation(unittest.TestCase):
    setUp = WorkerSplit.setUp
    cleanup = WorkerSplit.cleanup
    scalar = WorkerSplit.scalar

    def upgrade(self):
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/017_paged_preparation.sql').read_text())

    def header(self, epoch, prefix=None, count=300, size=75_000_000, source_epoch=0):
        return self.scalar('SELECT shadow_v2.begin_paged(%s,%s,%s,20,%s,%s,%s,%s,true)',
                           (epoch,H0,H1,Jsonb(prefix or []),count,size,source_epoch))

    def test_large_plan_commits_fixed_metadata_and_resumes_cursor(self):
        self.upgrade()
        epoch=self.scalar("SELECT shadow_v2.acquire('test')")
        observer=psycopg.connect(self.dsn,dbname=self.name,autocommit=True)
        self.addCleanup(observer.close)
        with self.c.transaction():
            plan=self.header(epoch)
            for start in range(0,300,100):
                self.c.execute("INSERT INTO shadow_v2.steps(plan_id,ordinal,kind,evidence) SELECT %s,n,'apply',jsonb_build_object('ordinal',n,'payload',repeat('a',240000)) FROM generate_series(%s::integer,%s::integer) n",(plan,start,start+99))
                self.assertEqual(observer.execute('SELECT count(*) FROM shadow_v2.plans').fetchone()[0],0)
            self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.steps WHERE plan_id=%s',(plan,)),300)
        self.assertEqual(self.scalar('SELECT evidence_bytes FROM shadow_v2.plans WHERE id=%s',(plan,)),75_000_000)
        with self.assertRaisesRegex(psycopg.Error,'immutable'):
            self.c.execute('UPDATE shadow_v2.plans SET step_count=301 WHERE id=%s',(plan,))
        self.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)',(epoch,plan))
        self.assertEqual(self.scalar('SELECT cursor FROM shadow_v2.plans WHERE id=%s',(plan,)),1)
        self.assertEqual(self.scalar('SELECT checkpoint_score FROM shadow_v2.control'),10)
        self.c.execute("UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp()-interval '1 hour'")
        replacement=self.scalar("SELECT shadow_v2.acquire('replacement')")
        self.assertGreater(replacement,epoch)
        with self.assertRaisesRegex(psycopg.Error,'stale owner'):
            self.c.execute('SELECT shadow_v2.finish_step(%s,%s,1)',(epoch,plan))
        self.c.execute('SELECT shadow_v2.finish_step(%s,%s,1)',(replacement,plan))
        self.assertEqual(self.scalar('SELECT cursor FROM shadow_v2.plans WHERE id=%s',(plan,)),2)
        self.assertEqual(self.scalar('SELECT checkpoint_score FROM shadow_v2.control'),10)

    def test_later_page_failure_rolls_back_header_charge_and_invalidation(self):
        self.upgrade()
        epoch=self.scalar("SELECT shadow_v2.acquire('test')")
        self.c.execute('UPDATE shadow_v2.serving SET ready=true')
        with self.assertRaisesRegex(psycopg.errors.CheckViolation,'steps_kind_check'):
            with self.c.transaction():
                plan=self.header(epoch,[{'kind':'remove','evidence':{}}],source_epoch=None)
                self.c.execute("INSERT INTO shadow_v2.steps VALUES(%s,1,'apply','{}')",(plan,))
                self.assertEqual(self.scalar('SELECT retained_bytes FROM shadow_v2.control'),75_000_000)
                self.assertTrue(self.scalar('SELECT invalidation_pending FROM shadow_v2.serving'))
                self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.steps WHERE plan_id=%s',(plan,)),2)
                self.c.execute("INSERT INTO shadow_v2.steps VALUES(%s,2,'invalid','{}')",(plan,))
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.plans'),0)
        self.assertEqual(self.scalar('SELECT retained_bytes FROM shadow_v2.control'),0)
        self.assertIsNone(self.scalar('SELECT active_plan FROM shadow_v2.control'))
        self.assertTrue(self.scalar('SELECT ready FROM shadow_v2.serving'))
        self.assertEqual(self.scalar('SELECT reorg_epoch FROM shadow_v2.serving'),0)

    def test_reorg_invalidates_atomically_before_visible_steps(self):
        self.upgrade()
        epoch=self.scalar("SELECT shadow_v2.acquire('test')")
        self.c.execute('UPDATE shadow_v2.serving SET ready=true')
        with self.c.transaction():
            plan=self.header(epoch,[{'kind':'remove','evidence':{}}],count=1,size=100,source_epoch=None)
        self.assertFalse(self.scalar('SELECT ready FROM shadow_v2.serving'))
        self.assertTrue(self.scalar('SELECT invalidation_pending FROM shadow_v2.serving'))
        self.assertEqual(self.scalar('SELECT source_epoch FROM shadow_v2.plans WHERE id=%s',(plan,)),1)
        self.assertEqual(self.scalar('SELECT checkpoint_score FROM shadow_v2.control'),10)

    def test_split_identity_rejects_unsplit_paged_admission(self):
        self.upgrade()
        epoch=self.scalar("SELECT shadow_v2.acquire('test')")
        with self.assertRaisesRegex(psycopg.Error,'format mismatch'):
            self.c.execute("SELECT shadow_v2.begin_paged(%s,%s,%s,20,'[]',0,2,NULL,false)",(epoch,H0,H1))
        self.assertIsNone(self.scalar('SELECT active_plan FROM shadow_v2.control'))

    def test_validation_runs_without_exclusive_ddl_lock(self):
        self.upgrade()  # autocommit releases DDL locks before validation
        other=psycopg.connect(self.dsn,dbname=self.name,autocommit=True)
        self.addCleanup(other.close)
        with other.transaction():
            other.execute('LOCK TABLE shadow_v2.plans IN ROW EXCLUSIVE MODE')
            self.c.execute("SET lock_timeout='500ms'")
            self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/017_paged_preparation_validate.sql').read_text())
        self.assertTrue(self.scalar("SELECT bool_and(convalidated) FROM pg_constraint WHERE conrelid='shadow_v2.plans'::regclass AND conname IN ('plans_step_count_check','plans_evidence_bytes_check')"))

    def test_retained_budget_and_per_row_limits_still_reject(self):
        self.upgrade()
        epoch=self.scalar("SELECT shadow_v2.acquire('test')")
        self.c.execute('UPDATE shadow_v2.control SET max_retained_bytes=100')
        with self.assertRaisesRegex(psycopg.errors.CheckViolation,'control_check'):
            self.header(epoch)
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.plans'),0)
        self.c.execute('UPDATE shadow_v2.control SET max_retained_bytes=100000000')
        with self.assertRaisesRegex(psycopg.errors.CheckViolation,'steps_evidence_check'):
            with self.c.transaction():
                plan=self.header(epoch)
                self.c.execute("INSERT INTO shadow_v2.steps VALUES(%s,0,'apply',jsonb_build_object('payload',repeat('a',8388608)))",(plan,))
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.plans'),0)
        self.assertEqual(self.scalar('SELECT retained_bytes FROM shadow_v2.control'),0)

del WorkerSplit

if __name__=='__main__': unittest.main()
