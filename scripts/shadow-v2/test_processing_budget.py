"""Raised source plans must also fit durable admission; use disposable DBs only."""
import unittest
import psycopg
import test_worker_split as original
ROOT, H0, H1 = original.ROOT, original.H0, original.H1

class ProcessingBudget(unittest.TestCase):
    setUp = original.WorkerSplit.setUp
    cleanup = original.WorkerSplit.cleanup
    scalar = original.WorkerSplit.scalar

    def install(self):
        self.c.execute((ROOT/'deploy/hetzner/processing-budget.sql').read_text())

    def test_large_plan_admitted_only_after_upgrade_and_cursor_remains_atomic(self):
        epoch = self.scalar("SELECT shadow_v2.acquire('test')")
        query = """SELECT shadow_v2.begin_canonical(%s,%s,%s,20,
          (SELECT jsonb_agg(jsonb_build_object('kind','anchor','evidence',
          jsonb_build_object('padding',repeat('x',4*1024*1024))))
          FROM generate_series(1,17)))"""
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.c.execute(query,(epoch,H0,H1))
        self.assertIsNone(self.scalar('SELECT active_plan FROM shadow_v2.control'))
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.steps'),0)
        self.install()
        plan = self.scalar(query,(epoch,H0,H1))
        self.assertEqual(self.scalar('SELECT active_plan FROM shadow_v2.control'),plan)
        self.assertGreater(self.scalar('SELECT evidence_bytes FROM shadow_v2.plans WHERE id=%s',(plan,)),64*1024*1024)
        self.assertEqual(self.scalar('SELECT cursor FROM shadow_v2.plans WHERE id=%s',(plan,)),0)
        self.assertEqual(self.scalar('SELECT checkpoint_score FROM shadow_v2.control'),10)
        self.assertFalse(self.scalar('SELECT ready FROM shadow_v2.control'))

    def test_constraints_remain_bounded_and_upgrade_is_repeatable(self):
        self.install(); self.install()
        query="""INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,
          required_consumers,step_count,evidence_bytes) VALUES(%s,%s,20,
          ARRAY['ingestor','projection'],%s,%s)"""
        self.c.execute(query,(H0,H1,262144,536870912))
        for steps,size in [(262145,0),(0,536870913),(-1,0),(0,-1)]:
            with self.assertRaises(psycopg.errors.CheckViolation):
                self.c.execute(query,(H0,H1,steps,size))

if __name__=='__main__': unittest.main()
