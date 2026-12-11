"""Singleton-key replay predicates preserve state and avoid bloated-heap scans."""
import re
import unittest
import psycopg
from psycopg.types.json import Jsonb
import test_worker_split as fixtures

ROOT=fixtures.ROOT
MIGRATION=ROOT/'crates/tn12-indexer-db/shadow-migrations/011_serving_bank_key.sql'
FUNCTIONS=['shadow_v2.guard_statement()', 'shadow_v2.guard_write()',
           'serving_v2.apply_row(text,jsonb,jsonb)', 'serving_v2.apply_delta(bigint,text,jsonb,jsonb)',
           'serving_v2.apply_page(jsonb)', 'serving_v2.reverse_page()']

class BankKey(unittest.TestCase):
    def setUp(self):
        self.fixture=fixtures.ServingBank('runTest');self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups);self.c=self.fixture.c
        for name in ['009_serving_portfolio_undo.sql','010_serving_undo_batches.sql']:
            self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations'/name).read_text())
        self.old=self.definitions()
        if MIGRATION.exists():self.c.execute(MIGRATION.read_text())

    def definitions(self):
        return {name:self.c.execute('SELECT prosrc,proconfig,proacl::text,prosecdef,pg_get_functiondef(oid) AS ddl FROM pg_proc WHERE oid=%s::regprocedure',(name,)).fetchone() for name in FUNCTIONS}

    def snapshot(self):
        return {name:self.c.execute(query).fetchall() for name,query in (
            ('parent','SELECT * FROM parent ORDER BY id'),('child','SELECT * FROM child ORDER BY id'),
            ('undo','SELECT * FROM serving_v2.projection_undo ORDER BY id'),('bank','SELECT * FROM serving_v2.bank'))}

    def capture(self):self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')

    def test_capture_queries_use_pk_on_large_singleton_heap(self):
        self.c.execute('ALTER TABLE serving_v2.bank SET (autovacuum_enabled=false)')
        self.c.execute('ALTER TABLE serving_v2.bank ADD COLUMN padding text')
        self.c.execute('ALTER TABLE serving_v2.bank ALTER COLUMN padding SET STORAGE PLAIN')
        self.c.execute("SET enable_seqscan=off;DO $$ BEGIN FOR i IN 1..900 LOOP UPDATE serving_v2.bank SET padding=repeat('x',5000) WHERE singleton;END LOOP;END $$;RESET enable_seqscan")
        self.c.execute('ALTER TABLE serving_v2.bank DROP COLUMN padding')
        self.c.execute('VACUUM (TRUNCATE FALSE,ANALYZE) serving_v2.bank')
        self.assertGreater(self.c.execute("SELECT pg_relation_size('serving_v2.bank') AS n").fetchone()['n'],6000000)
        body=self.definitions()['shadow_v2.guard_write()']['prosrc']
        query=re.search(r'SELECT capture_projection INTO STRICT capture (FROM serving_v2.bank[^;]+);',body)[1]
        # Exercise the actual lookup selected by the trigger with ordinary planner settings.
        plan=self.c.execute('EXPLAIN(ANALYZE,BUFFERS,FORMAT JSON) SELECT capture_projection '+query.replace(' FOR UPDATE','')).fetchone()['QUERY PLAN'][0]['Plan']
        self.assertEqual(plan['Node Type'],'Index Scan')
        self.assertEqual(plan['Index Name'],'bank_pkey')
        self.assertLess(plan['Shared Hit Blocks'],32)
        update=re.search(r'(UPDATE serving_v2.bank SET projection_bytes=projection_bytes-removed_size\+size[^;]*);',body)[1]
        update=re.sub(r'\bremoved_size\b','0',update)
        update=re.sub(r'\bsize\b','1',update)
        write_plan=self.c.execute('EXPLAIN(FORMAT JSON) '+update).fetchone()['QUERY PLAN'][0]['Plan']
        self.assertEqual(write_plan['Plans'][0]['Index Name'],'bank_pkey')
        self.capture();self.c.execute("INSERT INTO parent SELECT n,'value' FROM generate_series(1,128)n")
        self.assertEqual(self.c.execute('SELECT count(*) AS n FROM serving_v2.projection_undo').fetchone()['n'],128)
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        self.assertEqual(self.c.execute('SELECT serving_v2.reverse_page() AS n').fetchone()['n'],128)
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'],0)

    def test_only_key_predicates_change_function_bodies_settings_and_acl(self):
        current=self.definitions()
        for name,old in self.old.items():
            with self.subTest(name=name):
                new=current[name]
                self.assertIn('WHERE singleton',new['prosrc'])
                normalized=(new['prosrc'].replace('WHERE singleton AND ','WHERE ')
                    .replace('WHERE singleton FOR ','FOR ')
                    .replace(' WHERE singleton;', ';').replace(' WHERE singleton);', ');'))
                self.assertEqual(normalized,old['prosrc'])
                for field in ['proconfig','proacl','prosecdef']:self.assertEqual(new[field],old[field])

    def test_canonical_replay_and_duplicate_page_keep_exact_cursor(self):
        page=[{'id':1,'table_name':'parent','before_row':None,'after_row':{'id':1,'value':'first'}},
              {'id':2,'table_name':'parent','before_row':{'id':1,'value':'first'},'after_row':{'id':1,'value':'last'}}]
        for _ in range(2):self.c.execute('SELECT serving_v2.apply_page(%s)',(Jsonb(page),))
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchall(),[{'id':1,'value':'last'}])
        self.assertEqual(self.c.execute('SELECT delta_cursor,projection_bytes FROM serving_v2.bank').fetchone(),{'delta_cursor':2,'projection_bytes':0})

    def test_mixed_projection_history_restores_exact_baseline(self):
        self.capture()
        self.c.execute("INSERT INTO parent SELECT n,'first' FROM generate_series(1,140)n")
        self.c.execute("UPDATE parent SET value='second'")
        self.c.execute('INSERT INTO child VALUES(1,1)')
        self.c.execute('DELETE FROM parent WHERE id=1')
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        total=0
        while True:
            n=self.c.execute('SELECT serving_v2.reverse_page() AS n').fetchone()['n']
            if not n:break
            total+=n
        self.assertEqual(total,283)
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchall(),[])
        self.assertEqual(self.c.execute('SELECT * FROM child').fetchall(),[])
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'],0)

    def test_stale_epoch_and_sealed_bank_reject_before_mutation(self):
        self.capture()
        for setting in ['build_epoch=1','building=false']:
            self.c.execute('UPDATE serving_v2.bank SET '+setting);before=self.snapshot()
            with self.assertRaisesRegex(psycopg.Error,'sealed'):self.c.execute("INSERT INTO parent VALUES(1,'forbidden')")
            self.assertEqual(self.snapshot(),before)
            with self.assertRaises(psycopg.Error):self.fixture.delta(1,'parent',None,{'id':1,'value':'forbidden'})
            self.assertEqual(self.snapshot(),before)
            self.c.execute('UPDATE serving_v2.bank SET build_epoch=0,building=true')

    def test_row_and_total_byte_bounds_roll_back_the_statement(self):
        self.capture();before=self.snapshot()
        with self.assertRaisesRegex(psycopg.Error,'row exceeds byte budget'):
            self.c.execute("INSERT INTO parent VALUES(1,repeat('x',8388608))")
        self.assertEqual(self.snapshot(),before)
        self.c.execute('UPDATE serving_v2.bank SET projection_bytes=134217720')
        before=self.snapshot()
        with self.assertRaises(psycopg.errors.CheckViolation):self.c.execute("INSERT INTO parent VALUES(1,'too much')")
        self.assertEqual(self.snapshot(),before)

    def test_late_preimage_failure_preserves_caller_role_and_all_state(self):
        self.capture();self.c.execute("INSERT INTO parent VALUES(1,'a'),(2,'b')")
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        self.c.execute("UPDATE parent SET value='corrupt' WHERE id=1")
        before=self.snapshot()
        for role in ['origin','local','replica']:
            self.c.execute("SELECT set_config('session_replication_role',%s,false)",(role,))
            with self.c.transaction():
                with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):
                    with self.c.transaction():self.c.execute('SELECT serving_v2.reverse_page()')
                self.assertEqual(self.snapshot(),before)
                self.assertEqual(self.c.execute('SHOW session_replication_role').fetchone()['session_replication_role'],role)

    def test_missing_bank_is_never_an_empty_success(self):
        self.c.execute('DELETE FROM serving_v2.bank')
        with self.assertRaisesRegex(psycopg.Error,'sealed'):self.c.execute("INSERT INTO parent VALUES(1,'forbidden')")
        with self.assertRaises(psycopg.Error):self.fixture.delta(1,'parent',None,{'id':1,'value':'forbidden'})
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchall(),[])

    def test_migration_rejects_missing_singleton_check_or_primary_key(self):
        for constraint in ['bank_singleton_check','bank_pkey']:
            with self.subTest(constraint=constraint),self.c.transaction():
                self.c.execute('ALTER TABLE serving_v2.bank DROP CONSTRAINT '+constraint)
                before=self.definitions()
                with self.assertRaisesRegex(psycopg.Error,'validated singleton key and check'):
                    with self.c.transaction():self.c.execute(MIGRATION.read_text())
                self.assertEqual(self.definitions(),before)
                raise psycopg.Rollback()

    def test_false_or_duplicate_bank_rows_remain_forbidden(self):
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.c.execute('UPDATE serving_v2.bank SET singleton=false')
        with self.assertRaises(psycopg.errors.UniqueViolation):
            self.c.execute('INSERT INTO serving_v2.bank SELECT * FROM serving_v2.bank')

    def test_reapplication_and_exact_function_rollback_preserve_undo(self):
        self.capture();self.c.execute("INSERT INTO parent VALUES(1,'a'),(2,'b')")
        before=self.snapshot()
        self.c.execute(MIGRATION.read_text());self.c.execute(MIGRATION.read_text())
        self.assertEqual(self.snapshot(),before)
        for value in self.old.values():self.c.execute(value['ddl'])
        self.assertEqual(self.definitions(),self.old)
        self.assertEqual(self.snapshot(),before)
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        self.assertEqual(self.c.execute('SELECT serving_v2.reverse_page() AS n').fetchone()['n'],2)
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'],0)

if __name__=='__main__':unittest.main()
