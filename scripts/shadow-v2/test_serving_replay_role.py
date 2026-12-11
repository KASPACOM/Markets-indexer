"""Replication context must not escape bounded serving undo replay."""
import unittest

import psycopg
from psycopg.types.json import Jsonb

import test_worker_split as fixtures

ROOT = fixtures.ROOT
from serving import verify_constraints


class ReplayRole(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.ServingBank('runTest')
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.c = self.fixture.c

    def role(self, value=None):
        if value is not None:
            self.c.execute("SELECT set_config('session_replication_role',%s,false)", (value,))
        return self.c.execute('SHOW session_replication_role').fetchone()['session_replication_role']

    def snapshot(self):
        return {name: self.c.execute(query).fetchall() for name, query in (
            ('parent', 'SELECT * FROM parent ORDER BY id'),
            ('child', 'SELECT * FROM child ORDER BY id'),
            ('undo', 'SELECT * FROM serving_v2.projection_undo ORDER BY id'),
            ('bank', 'SELECT * FROM serving_v2.bank'))}

    def projected(self, count=3):
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute("INSERT INTO parent SELECT n,'first' FROM generate_series(1,%s) n", (count,))
        self.c.execute("UPDATE parent SET value='second'")
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')

    def test_reverse_restores_each_caller_role_and_ordinary_guards(self):
        for role in ('origin', 'local', 'replica'):
            with self.subTest(role=role):
                self.role('origin')
                self.projected()
                cursor = self.c.execute('SELECT delta_cursor FROM serving_v2.bank').fetchone()
                self.role(role)
                self.assertEqual(self.c.execute('SELECT serving_v2.reverse_page() AS n').fetchone()['n'], 6)
                self.assertEqual(self.role(), role)
                self.assertEqual(self.c.execute('SELECT * FROM parent').fetchall(), [])
                self.assertEqual(self.c.execute('SELECT * FROM serving_v2.projection_undo').fetchall(), [])
                self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'], 0)
                self.assertEqual(self.c.execute('SELECT delta_cursor FROM serving_v2.bank').fetchone(), cursor)
                # Replica intentionally suppresses normal triggers. Switching back
                # must restore the guards, and origin/local must never lose them.
                if role == 'replica':
                    self.role('origin')
                with self.assertRaises(psycopg.errors.ForeignKeyViolation):
                    self.c.execute('INSERT INTO child VALUES(1,999)')
                self.c.execute('UPDATE serving_v2.bank SET building=false')
                with self.assertRaisesRegex(psycopg.Error, 'sealed'):
                    self.c.execute("INSERT INTO parent VALUES(1,'forbidden')")
                self.c.execute('UPDATE serving_v2.bank SET building=true')

    def test_caught_mid_page_error_restores_role_and_all_state(self):
        self.projected(70)  # 140 stacked entries, crosses the page boundary.
        self.c.execute("UPDATE parent SET value='corrupt' WHERE id=7")
        before = self.snapshot()
        for role in ('origin', 'local', 'replica'):
            with self.subTest(role=role):
                self.role(role)
                # Catch inside the same outer transaction, as a retrying worker
                # might do. Both GUC and partial row/undo changes must roll back.
                with self.c.transaction():
                    with self.assertRaisesRegex(psycopg.Error, 'preimage mismatch'):
                        with self.c.transaction():
                            self.c.execute('SELECT serving_v2.reverse_page()')
                    self.assertEqual(self.role(), role)
                    self.assertEqual(self.snapshot(), before)
                self.assertEqual(self.role(), role)
        self.role('origin')
        self.c.execute("UPDATE parent SET value='second' WHERE id=7")
        self.assertEqual(self.c.execute('SELECT serving_v2.reverse_page() AS n').fetchone()['n'], 128)
        self.assertEqual(self.c.execute('SELECT serving_v2.reverse_page() AS n').fetchone()['n'], 12)
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'], 0)

    def test_standalone_apply_preserves_role_on_success_and_caught_sql_error(self):
        for index, role in enumerate(('origin', 'local', 'replica'), 1):
            with self.subTest(role=role):
                self.role(role)
                before = {'id': index, 'value': 'a'}
                self.c.execute("SELECT serving_v2.apply_row('parent',NULL,%s)", (Jsonb(before),))
                self.assertEqual(self.role(), role)
                with self.c.transaction():
                    with self.assertRaises(psycopg.errors.NotNullViolation):
                        with self.c.transaction():
                            self.c.execute("SELECT serving_v2.apply_row('parent',%s,%s)",
                                           (Jsonb(before), Jsonb({'id': None, 'value': 'bad'})))
                    self.assertEqual(self.role(), role)
                    self.assertEqual(self.c.execute('SELECT * FROM parent WHERE id=%s', (index,)).fetchone(), before)

    def test_reverse_explicit_fences_work_in_replica_mode(self):
        self.projected()
        for setting in ('building=false', 'build_epoch=1', 'capture_projection=true'):
            with self.subTest(setting=setting):
                self.c.execute('UPDATE serving_v2.bank SET ' + setting)
                before = self.snapshot()
                self.role('local')
                with self.assertRaisesRegex(psycopg.Error, 'sealed or capturing'):
                    self.c.execute('SELECT serving_v2.reverse_page()')
                self.assertEqual(self.role(), 'local')
                self.assertEqual(self.snapshot(), before)
                self.c.execute('UPDATE serving_v2.bank SET building=true,build_epoch=0,capture_projection=false')

    def test_migration_repeat_preserves_state_and_invoker_boundary(self):
        self.projected()
        before = self.snapshot()
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/008_serving_replay_role.sql').read_text())
        self.assertEqual(self.snapshot(), before)
        rows = self.c.execute("""SELECT p.prosecdef, p.proconfig,
            EXISTS(SELECT 1 FROM aclexplode(p.proacl) a
                   WHERE a.grantee=0 AND a.privilege_type='EXECUTE') AS public_execute
            FROM pg_proc p WHERE p.oid IN (
                'serving_v2.reverse_page()'::regprocedure,
                'serving_v2.apply_row(text,jsonb,jsonb)'::regprocedure)""").fetchall()
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(not row['prosecdef'] and not row['public_execute'] for row in rows))
        self.assertEqual(sum('session_replication_role=replica' in row['proconfig'] for row in rows), 1)

    def test_fk_validation_still_rejects_replayed_missing_dependency(self):
        self.fixture.delta(1, 'child', None, {'id': 1, 'parent_id': 999})
        self.assertEqual(self.role(), 'origin')
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):
            verify_constraints(self.c)

    def test_prior_migrations_restore_old_functions_without_losing_undo(self):
        self.projected()
        before = self.snapshot()
        for file in ('005_serving_pages.sql', '006_serving_metadata.sql',
                     '007_serving_indexed_keys.sql'):
            self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations'/file).read_text())
        self.assertEqual(self.snapshot(), before)
        config = self.c.execute("SELECT proconfig FROM pg_proc WHERE oid='serving_v2.reverse_page()'::regprocedure").fetchone()['proconfig']
        self.assertNotIn('session_replication_role=replica', config)
        self.assertEqual(self.c.execute('SELECT serving_v2.reverse_page() AS n').fetchone()['n'], 6)
        self.assertEqual(self.role(), 'origin')
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchall(), [])
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'], 0)


if __name__ == '__main__':
    unittest.main()
