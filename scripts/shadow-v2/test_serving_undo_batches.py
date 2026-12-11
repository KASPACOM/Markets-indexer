"""Bounded insert-only undo pages preserve ordered replay's state and fences."""
import unittest
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
import test_worker_split as fixtures
from serving import verify_constraints

ROOT=fixtures.ROOT
MIGRATION=ROOT/'crates/tn12-indexer-db/shadow-migrations/010_serving_undo_batches.sql'

class UndoBatches(unittest.TestCase):
    def setUp(self):
        self.fixture=fixtures.ServingBank('runTest')
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.c=self.fixture.c
        if MIGRATION.exists(): self.c.execute(MIGRATION.read_text())

    def insert(self, count=3):
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute("INSERT INTO parent SELECT n,'value' FROM generate_series(1,%s) n",(count,))
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')

    def snapshot(self):
        return {name:self.c.execute(query).fetchall() for name,query in (
            ('parent','SELECT * FROM parent ORDER BY id'),('child','SELECT * FROM child ORDER BY id'),
            ('undo','SELECT * FROM serving_v2.projection_undo ORDER BY id'),('bank','SELECT * FROM serving_v2.bank'))}

    def reverse(self):
        return self.c.execute('SELECT serving_v2.reverse_page() AS n').fetchone()['n']

    def forbid_ordered(self):
        self.c.execute("""CREATE OR REPLACE FUNCTION serving_v2.apply_row(p_table text,p_before jsonb,p_after jsonb)
            RETURNS void LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'ordered replay invoked'; END $$""")

    def test_insert_page_uses_batch_and_preserves_cursor(self):
        self.insert(256)
        self.forbid_ordered()
        cursor=self.c.execute('SELECT delta_cursor FROM serving_v2.bank').fetchone()
        self.assertEqual(self.reverse(),128)
        self.assertEqual([r['id'] for r in self.c.execute('SELECT id FROM parent ORDER BY id')],list(range(1,129)))
        self.assertEqual(self.reverse(),128)
        self.assertEqual(self.reverse(),0)
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'],0)
        self.assertEqual(self.c.execute('SELECT delta_cursor FROM serving_v2.bank').fetchone(),cursor)

    def test_corrupt_or_missing_preimage_rolls_back_full_page(self):
        for action in ("UPDATE parent SET value='corrupt' WHERE id=2",'DELETE FROM parent WHERE id=2'):
            with self.subTest(action=action),self.c.transaction():
                self.insert()
                self.c.execute(action)
                before=self.snapshot()
                with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):
                    with self.c.transaction():self.reverse()
                self.assertEqual(self.snapshot(),before)
                raise psycopg.Rollback()

    def test_duplicate_key_cannot_charge_two_records_for_one_delete(self):
        self.insert()
        self.c.execute("""INSERT INTO serving_v2.projection_undo(table_name,before_row,after_row,charged_bytes)
            SELECT table_name,before_row,after_row,charged_bytes FROM serving_v2.projection_undo ORDER BY id LIMIT 1""")
        self.c.execute('UPDATE serving_v2.bank SET projection_bytes=(SELECT sum(charged_bytes) FROM serving_v2.projection_undo)')
        before=self.snapshot()
        with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):self.reverse()
        self.assertEqual(self.snapshot(),before)

    def test_failure_after_target_delete_rolls_back_data_and_bookkeeping(self):
        self.insert()
        self.c.execute("""CREATE FUNCTION fail_undo() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'injected bookkeeping failure'; END $$;
            CREATE TRIGGER fail_undo BEFORE DELETE ON serving_v2.projection_undo
            FOR EACH STATEMENT EXECUTE FUNCTION fail_undo();
            ALTER TABLE serving_v2.projection_undo ENABLE ALWAYS TRIGGER fail_undo""")
        before=self.snapshot()
        with self.c.transaction():
            with self.assertRaisesRegex(psycopg.Error,'bookkeeping failure'):
                with self.c.transaction():self.reverse()
            self.assertEqual(self.snapshot(),before)
            self.assertEqual(self.c.execute('SHOW session_replication_role').fetchone()['session_replication_role'],'origin')

    def test_mixed_updates_keep_exact_order(self):
        self.insert()
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute("UPDATE parent SET value='updated'")
        self.c.execute('DELETE FROM parent WHERE id=2')
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        self.assertEqual(self.reverse(),7)
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchall(),[])
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'],0)

    def test_cross_table_boundary_keeps_cascades_and_fk_validation(self):
        self.insert(128)
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute('INSERT INTO child SELECT n,n FROM generate_series(1,128) n')
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        self.assertEqual(self.reverse(),128)
        self.assertEqual(self.c.execute('SELECT count(*) AS n FROM parent').fetchone()['n'],128)
        self.assertEqual(self.c.execute('SELECT * FROM child').fetchall(),[])
        self.assertEqual(self.reverse(),128)
        verify_constraints(self.c)
        self.fixture.delta(1,'child',None,{'id':1,'parent_id':999})
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):verify_constraints(self.c)

    def test_composite_bytea_key_and_quoted_identifiers(self):
        self.c.execute('CREATE TABLE "odd history"("owner key" bytea,"key2" bigint,"value" text,PRIMARY KEY("owner key","key2"))')
        self.c.execute('CREATE TRIGGER capture AFTER INSERT ON "odd history" FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_write()')
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute("INSERT INTO \"odd history\" VALUES(decode('abcd','hex'),1,'a'),(decode('abcd','hex'),2,'b')")
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        self.forbid_ordered()
        self.assertEqual(self.reverse(),2)
        self.assertEqual(self.c.execute('SELECT * FROM "odd history"').fetchall(),[])

    def test_bulk_matches_ordered_replay_page_for_page(self):
        self.insert(300)
        baseline=self.snapshot()
        expected=[]
        with self.c.transaction():
            self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/005_serving_pages.sql').read_text())
            self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/008_serving_replay_role.sql').read_text())
            for _ in range(4):
                expected.append((self.reverse(),self.snapshot()))
            raise psycopg.Rollback()
        self.assertEqual(self.snapshot(),baseline)
        for count,state in expected:
            self.assertEqual(self.reverse(),count)
            self.assertEqual(self.snapshot(),state)

    def test_mixed_tables_cannot_skip_intervening_events(self):
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        for n in range(1,4):
            self.c.execute("INSERT INTO parent VALUES(%s,'value')",(n,))
            self.c.execute('INSERT INTO child VALUES(%s,%s)',(n,n))
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        self.assertEqual(self.reverse(),6)
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchall(),[])
        self.assertEqual(self.c.execute('SELECT * FROM child').fetchall(),[])

    def test_inheritance_requires_ordered_fallback(self):
        self.insert()
        self.c.execute('CREATE TABLE inherited_parent() INHERITS(parent)')
        self.forbid_ordered()
        with self.assertRaisesRegex(psycopg.Error,'ordered replay invoked'):self.reverse()

    def test_rewrite_rule_requires_ordered_fallback(self):
        self.insert()
        self.c.execute('CREATE RULE keep_parent AS ON DELETE TO parent DO INSTEAD NOTHING')
        self.forbid_ordered()
        with self.assertRaisesRegex(psycopg.Error,'ordered replay invoked'):self.reverse()

    def test_deferred_primary_key_requires_ordered_fallback(self):
        self.c.execute('CREATE TABLE deferred_history(id bigint PRIMARY KEY DEFERRABLE,value text)')
        self.c.execute('CREATE TRIGGER capture AFTER INSERT ON deferred_history FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_write()')
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute("INSERT INTO deferred_history VALUES(1,'a'),(2,'b')")
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        self.forbid_ordered()
        with self.assertRaisesRegex(psycopg.Error,'ordered replay invoked'):self.reverse()

    def test_epoch_and_capture_fences_reject_without_changes(self):
        self.insert()
        for setting in ('building=false','build_epoch=1','capture_projection=true'):
            self.c.execute('UPDATE serving_v2.bank SET '+setting)
            before=self.snapshot()
            with self.assertRaisesRegex(psycopg.Error,'sealed or capturing'):self.reverse()
            self.assertEqual(self.snapshot(),before)
            self.c.execute('UPDATE serving_v2.bank SET building=true,build_epoch=0,capture_projection=false')

    def test_each_callers_replication_role_restored(self):
        for role in ('origin','local','replica'):
            self.c.execute("SET session_replication_role='origin'")
            self.insert()
            self.c.execute("SELECT set_config('session_replication_role',%s,false)",(role,))
            self.assertEqual(self.reverse(),3)
            self.assertEqual(self.c.execute('SHOW session_replication_role').fetchone()['session_replication_role'],role)
        self.c.execute("SET session_replication_role='origin'")

    def test_active_replica_trigger_requires_ordered_fallback(self):
        self.insert()
        self.c.execute("""CREATE FUNCTION audit_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN OLD; END $$;
            CREATE TRIGGER audit_delete AFTER DELETE ON parent FOR EACH ROW EXECUTE FUNCTION audit_delete();
            ALTER TABLE parent ENABLE ALWAYS TRIGGER audit_delete""")
        self.forbid_ordered()
        with self.assertRaisesRegex(psycopg.Error,'ordered replay invoked'):self.reverse()

    def test_row_security_requires_ordered_fallback(self):
        self.insert()
        self.c.execute('ALTER TABLE parent ENABLE ROW LEVEL SECURITY')
        self.forbid_ordered()
        with self.assertRaisesRegex(psycopg.Error,'ordered replay invoked'):self.reverse()

    def test_byte_budget_stops_before_next_record(self):
        self.insert(3)
        self.c.execute('UPDATE serving_v2.projection_undo SET charged_bytes=6000000')
        self.c.execute('UPDATE serving_v2.bank SET projection_bytes=18000000')
        self.assertEqual(self.reverse(),2)
        self.assertEqual(self.c.execute('SELECT id FROM parent').fetchone()['id'],1)
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'],6000000)
        self.assertEqual(self.reverse(),1)
        self.assertEqual(self.reverse(),0)

    def test_oversized_first_entry_rejected(self):
        self.insert()
        self.c.execute('UPDATE serving_v2.projection_undo SET charged_bytes=16777217 WHERE id=(SELECT max(id) FROM serving_v2.projection_undo)')
        before=self.snapshot()
        with self.assertRaisesRegex(psycopg.Error,'exceeds byte budget'):self.reverse()
        self.assertEqual(self.snapshot(),before)

    def test_migration_idempotence_acl_and_prior_function_rollback(self):
        self.insert()
        before=self.snapshot()
        self.c.execute(MIGRATION.read_text())
        self.c.execute(MIGRATION.read_text())
        self.assertEqual(self.snapshot(),before)
        row=self.c.execute("""SELECT prosecdef,proconfig,EXISTS(SELECT 1 FROM aclexplode(proacl) a
            WHERE a.grantee=0 AND privilege_type='EXECUTE') AS public_execute
            FROM pg_proc WHERE oid='serving_v2.reverse_page()'::regprocedure""").fetchone()
        self.assertFalse(row['prosecdef']);self.assertFalse(row['public_execute'])
        self.assertIn('session_replication_role=replica',row['proconfig'])
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/005_serving_pages.sql').read_text())
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/008_serving_replay_role.sql').read_text())
        self.assertEqual(self.snapshot(),before)
        self.assertEqual(self.reverse(),3)

if __name__=='__main__':unittest.main()
