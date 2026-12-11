"""Real PostgreSQL bank/epoch tests; projection subprocess is an isolated test seam."""
import os
import unittest
import uuid
from unittest.mock import patch

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
import serving
import test_worker_split


class ServingRetry(unittest.TestCase):
    def setUp(self):
        self.fixture = test_worker_split.WorkerSplit('runTest')
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.c = self.fixture.c
        self.keys = ['RETRY_SOURCE', 'RETRY_A', 'RETRY_B']
        self.old = {key: os.environ.get(key) for key in self.keys}
        self.names = []
        self.addCleanup(self.cleanup_banks)
        self.c.execute('CREATE TABLE covenants(covenant_id bytea PRIMARY KEY,genesis_txid bytea)')
        self.c.execute('CREATE TABLE blocks(hash bytea PRIMARY KEY,timestamp_ms bigint,is_chain_block boolean)')
        self.c.execute('INSERT INTO blocks VALUES(%s,1000,true)', (test_worker_split.H0,))
        self.c.execute('CREATE TABLE covenant_utxos(txid bytea PRIMARY KEY,status text,spent_block bytea,spent_by_txid bytea,created_block bytea)')
        self.c.execute('CREATE TABLE kcc20_projection_dirty(id bigint PRIMARY KEY)')
        self.c.execute('CREATE TABLE kcc20_projection_state(name text PRIMARY KEY,last_dirty_id bigint)')
        for name in ('activity_feed','owner_orders','market','token_page','owner_portfolio_assets','owner_action_history'):
            self.c.execute('INSERT INTO kcc20_projection_state VALUES(%s,0)', (name,))
        self.c.execute('CREATE TABLE kcc20_owner_action_backfill(singleton boolean PRIMARY KEY,ready boolean)')
        self.c.execute('INSERT INTO kcc20_owner_action_backfill VALUES(true,true)')
        self.c.execute('SELECT shadow_v2.install_guards()')
        os.environ[self.keys[0]] = make_conninfo(self.fixture.dsn, dbname=self.fixture.name)
        for key in self.keys[1:]:
            name = 'serving_retry_' + uuid.uuid4().hex
            self.names.append(name)
            self.fixture.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
            os.environ[key] = make_conninfo(self.fixture.dsn, dbname=name)
        serving.seed(self.keys[0], self.keys[1:])
        self.source = psycopg.connect(os.environ[self.keys[0]], autocommit=True, row_factory=dict_row)
        self.addCleanup(self.source.close)

    def cleanup_banks(self):
        for key, value in self.old.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        for name in self.names:
            self.fixture.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))

    def complete(self, value, reorg=False, finish=True):
        scalar = self.fixture.scalar
        epoch = scalar("SELECT shadow_v2.acquire('retry-test')")
        steps = [{'kind':'remove' if reorg else 'anchor','evidence':{'hash':test_worker_split.H0.hex()}}]
        plan = scalar('SELECT shadow_v2.begin_canonical(%s,%s,%s,10,%s)',
                      (epoch,test_worker_split.H0,test_worker_split.H0,Jsonb(steps)))
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)', (epoch,plan))
            self.c.execute('INSERT INTO fixture VALUES(1,%s) ON CONFLICT(id) DO UPDATE SET value=excluded.value', (value,))
            self.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)', (epoch,plan))
        if finish:
            self.fixture.finish(epoch,plan)
        return epoch,plan

    def build(self):
        return serving.build_once(self.source, self.keys[1:], 'test-projector')

    def published(self):
        return self.source.execute('SELECT bank,sequence,ready,reorg_epoch FROM shadow_v2.serving').fetchone()

    def assert_bank_value(self, value):
        selected = self.published()['bank']
        with psycopg.connect(os.environ[self.keys[1 if selected == 'a' else 2]]) as bank:
            self.assertEqual(bank.execute('SELECT value FROM fixture WHERE id=1').fetchone()[0],value)

    def test_completion_arriving_during_reversal_is_selected(self):
        self.complete('first')
        reverse = serving.reverse_projection
        def advance(bank):
            reverse(bank)
            self.complete('newest')
        with patch.object(serving,'reverse_projection',side_effect=advance), patch.object(serving.subprocess,'run'):
            self.assertTrue(self.build())
        self.assertEqual(self.published()['sequence'],2)
        self.assert_bank_value('newest')

    def test_reorg_during_projection_retries_without_publishing_old_target(self):
        self.complete('first')
        with patch.object(serving.subprocess,'run',side_effect=lambda *a,**kw:self.complete('reorg',reorg=True)):
            self.assertFalse(self.build())
        self.assertFalse(self.published()['ready'])
        self.assertEqual(self.published()['sequence'],0)
        with patch.object(serving.subprocess,'run'):
            self.assertTrue(self.build())
        self.assertEqual(self.published()['sequence'],2)
        self.assertEqual(self.published()['reorg_epoch'],1)
        self.assert_bank_value('reorg')

    def test_pending_invalidation_does_not_reverse_or_project(self):
        self.complete('first')
        epoch,plan = self.complete('reorg',reorg=True,finish=False)
        with patch.object(serving,'reverse_projection') as reverse, patch.object(serving.subprocess,'run') as project:
            self.assertFalse(self.build())
            reverse.assert_not_called()
            project.assert_not_called()
        self.fixture.finish(epoch,plan)
        with patch.object(serving.subprocess,'run'):
            self.assertTrue(self.build())
        self.assert_bank_value('reorg')

    def test_invalidation_during_reversal_defers_without_projection(self):
        self.complete('first')
        reverse = serving.reverse_projection
        pending = []
        def invalidate(bank):
            reverse(bank)
            pending.append(self.complete('reorg',reorg=True,finish=False))
        with patch.object(serving,'reverse_projection',side_effect=invalidate), patch.object(serving.subprocess,'run') as project:
            self.assertFalse(self.build())
            project.assert_not_called()
        self.fixture.finish(*pending[0])
        with patch.object(serving.subprocess,'run'):
            self.assertTrue(self.build())

    def test_constraint_failure_remains_fatal_and_unlocks_bank(self):
        self.complete('first')
        with patch.object(serving.subprocess,'run'), patch.object(serving,'verify_constraints',side_effect=ValueError('broken invariant')):
            with self.assertRaisesRegex(ValueError,'broken invariant'):
                self.build()
        self.assertFalse(self.published()['ready'])
        with psycopg.connect(os.environ[self.keys[0]],autocommit=True) as other:
            self.assertTrue(other.execute('SELECT pg_try_advisory_lock(%s)',(serving.BUILDER_LOCK,)).fetchone()[0])
            self.assertTrue(other.execute('SELECT pg_try_advisory_lock(%s)',(serving.BANK_LOCKS['a'],)).fetchone()[0])


if __name__ == '__main__':
    unittest.main()
