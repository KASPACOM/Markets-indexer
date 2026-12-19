"""PostgreSQL projection overlay reuse; no node, source or shared DB mutations."""
import unittest
from unittest.mock import patch
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
import serving
import test_serving_retry
import test_worker_split


class ProjectionReuse(unittest.TestCase):
    def setUp(self):
        self.fixture=test_serving_retry.ServingRetry('runTest')
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.starts=[]
        self.project_patch=patch.object(serving.subprocess,'run',side_effect=self.project)
        self.project_patch.start()
        self.addCleanup(self.project_patch.stop)

    def project(self,*args,**kwargs):
        with psycopg.connect(kwargs['env']['SHADOW_DATABASE_URL'],autocommit=True) as bank:
            bank.execute("SELECT set_config('serving_v2.epoch',%s,false)",(kwargs['env']['SERVING_BUILD_EPOCH'],))
            value=bank.execute("SELECT last_dirty_id FROM kcc20_projection_state WHERE name='activity_feed'").fetchone()[0]
            self.starts.append(value)
            bank.execute("UPDATE kcc20_projection_state SET last_dirty_id=last_dirty_id+1 WHERE name='activity_feed'")

    def build(self,value,**kwargs):
        self.fixture.complete(value,**kwargs)
        self.assertTrue(self.fixture.build())

    def warm(self):
        self.build('first')
        self.build('second')
        self.assertEqual(self.starts,[0,0])

    def test_disjoint_canonical_updates_retain_overlay_and_undo_stays_reversible(self):
        self.warm()
        with patch.object(serving,'reverse_projection',wraps=serving.reverse_projection) as reverse:
            self.build('third')
            reverse.assert_not_called()
        self.assertEqual(self.starts,[0,0,1])
        # Reorg forces complete reverse of BOTH retained projection writes.
        self.build('fourth',reorg=True)
        self.build('fifth')
        self.assertEqual(self.starts[-2:],[0,0])
        self.fixture.assert_bank_value('fifth')

    def test_canonical_overlap_reverses_before_exact_preimage_application(self):
        self.warm()
        f=self.fixture.fixture
        epoch=f.scalar("SELECT shadow_v2.acquire('overlap')")
        plan=f.scalar('SELECT shadow_v2.begin_canonical(%s,%s,%s,10,%s)',
                      (epoch,test_worker_split.H0,test_worker_split.H0,Jsonb([{'kind':'anchor','evidence':{'hash':test_worker_split.H0.hex()}}])))
        with f.c.transaction():
            f.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
            f.c.execute("UPDATE kcc20_projection_state SET last_dirty_id=5 WHERE name='activity_feed'")
            f.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)',(epoch,plan))
        f.finish(epoch,plan)
        with patch.object(serving,'reverse_projection',wraps=serving.reverse_projection) as reverse:
            self.assertTrue(self.fixture.build())
            reverse.assert_called_once()
        self.assertEqual(self.starts[-1],5)

    def test_unacknowledged_sealed_bank_reverses(self):
        self.warm()
        self.fixture.source.execute("UPDATE shadow_v2.bank_progress SET revision=revision+1 WHERE bank='a'")
        with patch.object(serving,'reverse_projection',wraps=serving.reverse_projection) as reverse:
            self.build('third')
            reverse.assert_called_once()
        self.assertEqual(self.starts[-1],0)

    def test_partially_built_bank_reverses(self):
        self.warm()
        with serving.connect(self.fixture.keys[1]) as bank:
            bank.execute('UPDATE serving_v2.bank SET building=true,verified=false')
        self.build('third')
        self.assertEqual(self.starts[-1],0)

    def test_failure_after_appending_retained_undo_recovers_full_overlay(self):
        self.warm()
        self.fixture.complete('third')
        def fail_after_write(*args,**kwargs):
            self.project(*args,**kwargs)
            raise RuntimeError('injected projection interruption')
        with patch.object(serving.subprocess,'run',side_effect=fail_after_write):
            with self.assertRaisesRegex(RuntimeError,'injected projection interruption'):
                self.fixture.build()
        self.assertEqual(self.starts[-1],1)
        self.assertEqual(self.fixture.published()['sequence'],2)
        self.assertTrue(self.fixture.build())
        self.assertEqual(self.starts[-1],0)
        self.fixture.assert_bank_value('third')

    def test_half_budget_rejects_reuse_before_queries(self):
        self.warm()
        with serving.connect(self.fixture.keys[1]) as bank:
            state=serving.one(bank,'SELECT * FROM serving_v2.bank')
        target=serving.eligible_target(self.fixture.source)
        self.assertFalse(serving.can_keep_projection(None,None,{k:v for k,v in dict(state,projection_bytes=67108864).items() if k!='projection_limit_bytes'},target))

    def test_migrated_budget_reuses_large_verified_overlay_but_keeps_reserve(self):
        self.warm()
        self.fixture.complete('third')
        with serving.connect(self.fixture.keys[1]) as bank:
            bank.execute(serving.BUDGET_SQL.read_text())
            state = serving.one(bank, 'SELECT * FROM serving_v2.bank')
            target = serving.eligible_target(self.fixture.source)
            self.assertEqual(state['projection_limit_bytes'], 536870912)
            self.assertTrue(serving.can_keep_projection(self.fixture.source, bank,
                dict(state, projection_bytes=132106761), target))
            self.assertFalse(serving.can_keep_projection(None, None,
                dict(state, projection_bytes=268435456), target))
            # Migration is repeatable and cannot bypass the hard database bound.
            bank.execute(serving.BUDGET_SQL.read_text())
            for value in (-1, 536870913):
                with self.assertRaises(psycopg.errors.CheckViolation):
                    bank.execute('UPDATE serving_v2.bank SET projection_bytes=%s', (value,))
            with self.assertRaises(psycopg.errors.CheckViolation):
                bank.execute('UPDATE serving_v2.bank SET projection_limit_bytes=2147483648')
            self.assertEqual(serving.one(bank, 'SELECT projection_bytes FROM serving_v2.bank')['projection_bytes'], state['projection_bytes'])

    def header_completion(self, extra=None):
        f=self.fixture.fixture
        epoch=f.scalar("SELECT shadow_v2.acquire('headers')")
        plan=f.scalar('SELECT shadow_v2.begin_canonical(%s,%s,%s,10,%s)',
                      (epoch,test_worker_split.H0,test_worker_split.H0,Jsonb([{'kind':'remove','evidence':{'hash':test_worker_split.H0.hex()}}])))
        with f.c.transaction():
            f.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
            f.c.execute('UPDATE blocks SET timestamp_ms=timestamp_ms+1')
            if extra:
                f.c.execute(extra)
            f.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)',(epoch,plan))
        f.finish(epoch,plan)

    def warm_headers(self):
        self.warm()
        # Move both banks beyond the earlier fixture writes.
        for _ in range(2):
            self.header_completion()
            self.assertTrue(self.fixture.build())

    def test_header_only_epoch_change_retains_overlay_and_refreshes_header(self):
        self.warm_headers()
        self.header_completion()
        with patch.object(serving,'reverse_projection',wraps=serving.reverse_projection) as reverse:
            self.assertTrue(self.fixture.build())
            reverse.assert_not_called()
        self.assertEqual(self.starts[-1],1)
        self.assertEqual(self.fixture.source.execute('SELECT checkpoint_ms FROM shadow_v2.serving').fetchone()['checkpoint_ms'],1003)

    def test_entire_interval_is_checked_not_only_final_header_completion(self):
        self.warm()
        # Bank A still needs the sequence-2 fixture write, so this header-only
        # target cannot reuse A's projection even though the last delta is safe.
        self.header_completion()
        with patch.object(serving,'reverse_projection',wraps=serving.reverse_projection) as reverse:
            self.assertTrue(self.fixture.build())
            reverse.assert_called_once()

    def test_non_header_tables_always_reject_cross_epoch_reuse(self):
        self.warm_headers()
        for statement in (
            'INSERT INTO kcc20_projection_dirty VALUES(0)',
            "INSERT INTO covenants VALUES(decode(repeat('01',32),'hex'),decode(repeat('02',32),'hex'))",
            "UPDATE fixture SET value='unknown-table'",
        ):
            with self.subTest(statement=statement):
                self.header_completion(statement)
                with serving.connect(self.fixture.keys[1]) as bank:
                    state=serving.one(bank,'SELECT * FROM serving_v2.bank')
                    self.assertFalse(serving.can_keep_projection(self.fixture.source,bank,state,serving.eligible_target(self.fixture.source)))
                # Restore both bank baselines so every case is independent.
                with patch.object(serving,'can_keep_projection',return_value=False):
                    self.assertTrue(self.fixture.build())
                    self.header_completion()
                    self.assertTrue(self.fixture.build())

    def test_header_reuse_still_rejects_projection_overlap_and_missing_ack(self):
        self.warm_headers()
        self.header_completion()
        with serving.connect(self.fixture.keys[1]) as bank:
            state=serving.one(bank,'SELECT * FROM serving_v2.bank')
            target=serving.eligible_target(self.fixture.source)
            self.assertTrue(serving.can_keep_projection(self.fixture.source,bank,state,target))
            bank.execute("UPDATE serving_v2.projection_undo SET table_name='blocks'")
            self.assertFalse(serving.can_keep_projection(self.fixture.source,bank,state,target))
            self.fixture.source.execute("UPDATE shadow_v2.bank_progress SET revision=revision+1 WHERE bank='a'")
            self.assertFalse(serving.can_keep_projection(self.fixture.source,bank,state,target))

    def test_new_completion_does_not_extend_checked_target(self):
        self.warm()
        self.fixture.complete('third')
        keep=serving.can_keep_projection
        def advance(source,bank,state,target):
            result=keep(source,bank,state,target)
            self.assertTrue(result)
            self.fixture.complete('fourth')
            return result
        with patch.object(serving,'can_keep_projection',side_effect=advance):
            self.assertTrue(self.fixture.build())
        self.assertEqual(self.fixture.published()['sequence'],3)
        self.fixture.assert_bank_value('third')
        self.assertTrue(self.fixture.build())
        self.fixture.assert_bank_value('fourth')


if __name__=='__main__':
    unittest.main()
