"""Ordered replay pages retain one atomic cursor and restore caller roles."""
import unittest
import psycopg
from psycopg.types.json import Jsonb
import test_worker_split as fixtures
ROOT = fixtures.ROOT

MIGRATION = ROOT/'crates/tn12-indexer-db/shadow-migrations/024_serving_page_commit.sql'

class PageCommit(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.ServingBank('runTest'); self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups); self.c = self.fixture.c
        for name in ['009_serving_portfolio_undo.sql', '010_serving_undo_batches.sql', '011_serving_bank_key.sql']:
            self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations'/name).read_text())
        if MIGRATION.exists(): self.c.execute(MIGRATION.read_text())

    def page(self, rows):
        return self.c.execute('SELECT serving_v2.apply_page(%s) n', (Jsonb(rows),)).fetchone()['n']

    def row(self, n, before, after):
        return {'id':n, 'table_name':'parent', 'before_row':before, 'after_row':after}

    def test_one_cursor_write_per_page_and_none_on_replay(self):
        self.c.execute('CREATE TABLE cursor_writes(n integer); INSERT INTO cursor_writes VALUES(0)')
        self.c.execute("CREATE FUNCTION count_cursor() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE cursor_writes SET n=n+1; RETURN NULL; END $$")
        self.c.execute('CREATE TRIGGER count_cursor AFTER UPDATE ON serving_v2.bank FOR EACH STATEMENT EXECUTE FUNCTION count_cursor(); ALTER TABLE serving_v2.bank ENABLE ALWAYS TRIGGER count_cursor')
        rows=[self.row(i, None, {'id':i,'value':'balance'}) for i in range(1,129)]
        self.assertEqual(self.page(rows),128)
        self.assertEqual(self.c.execute('SELECT n FROM cursor_writes').fetchone()['n'],1)
        self.assertEqual(self.page(rows),128)
        self.assertEqual(self.c.execute('SELECT n FROM cursor_writes').fetchone()['n'],1)

    def test_dependent_updates_remain_ordered_and_atomic(self):
        start={'id':1,'value':'balance=100,order=open'}
        fill={'id':1,'value':'balance=60,order=partial'}
        done={'id':1,'value':'balance=0,order=filled'}
        rows=[self.row(1,None,start),self.row(2,start,fill),self.row(3,fill,done)]
        self.assertEqual(self.page(rows),3)
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchone(),done)
        with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):
            self.page([self.row(4,done,fill),self.row(5,start,done)])
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchone(),done)
        self.assertEqual(self.c.execute('SELECT delta_cursor FROM serving_v2.bank').fetchone()['delta_cursor'],3)

    def test_role_restored_after_success_and_caught_failure(self):
        for i,role in enumerate(['origin','local','replica'],1):
            self.c.execute("SELECT set_config('session_replication_role',%s,false)",(role,))
            current={'id':i,'value':'a'}
            self.page([self.row(i*3,None,current)])
            self.assertEqual(self.c.execute('SHOW session_replication_role').fetchone()['session_replication_role'],role)
            with self.c.transaction():
                with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):
                    with self.c.transaction():
                        self.page([self.row(i*3+1,current,{'id':i,'value':'changed'}),
                                   self.row(i*3+2,{'id':i,'value':'wrong'},None)])
                self.assertEqual(self.c.execute('SHOW session_replication_role').fetchone()['session_replication_role'],role)
            self.assertEqual(self.c.execute('SELECT * FROM parent WHERE id=%s',(i,)).fetchone(),current)
            self.assertEqual(self.c.execute('SELECT delta_cursor FROM serving_v2.bank').fetchone()['delta_cursor'],i*3)

    def test_replayed_prefix_and_new_suffix(self):
        first={'id':1,'value':'first'}; second={'id':1,'value':'second'}
        self.page([self.row(1,None,first)])
        self.assertEqual(self.page([self.row(1,None,first),self.row(2,first,second)]),2)
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchone(),second)

    def test_epoch_seal_order_and_size_checks(self):
        for field in ['building=false','build_epoch=1']:
            self.c.execute('UPDATE serving_v2.bank SET '+field)
            with self.assertRaisesRegex(psycopg.Error,'sealed'): self.page([])
            self.c.execute('UPDATE serving_v2.bank SET building=true,build_epoch=0')
        row=self.row(1,None,{'id':1,'value':'a'})
        with self.assertRaisesRegex(psycopg.Error,'strictly ordered'): self.page([row,row])
        with self.assertRaisesRegex(psycopg.Error,'budget'): self.page([row]*129)
        self.assertEqual(self.c.execute('SELECT count(*) n FROM parent').fetchone()['n'],0)

if __name__ == '__main__': unittest.main()
