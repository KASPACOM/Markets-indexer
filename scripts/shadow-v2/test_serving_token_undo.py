"""Repeated token-summary refreshes retain one reversible net effect per token."""
import unittest
import psycopg
import serving
import test_serving_portfolio_undo as portfolio

ROOT=portfolio.fixtures.ROOT
UPGRADE=ROOT/'crates/tn12-indexer-db/shadow-migrations/015_serving_token_undo.sql'
TABLE='kcc20_token_summaries'

class TokenUndo(portfolio.PortfolioUndo):
    def setUp(self):
        super().setUp()
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/011_serving_bank_key.sql').read_text())
        self.c.execute(UPGRADE.read_text())
        self.c.execute(f'CREATE TABLE {TABLE}(token_id bytea PRIMARY KEY, balance numeric NOT NULL, payload text)')
        self.c.execute(f'CREATE TRIGGER fence BEFORE INSERT OR UPDATE OR DELETE ON {TABLE} FOR EACH STATEMENT EXECUTE FUNCTION shadow_v2.guard_statement()')
        self.c.execute(f'CREATE TRIGGER capture AFTER INSERT OR UPDATE OR DELETE ON {TABLE} FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_write()')

    def token_rows(self):
        return self.c.execute(f'SELECT * FROM {TABLE} ORDER BY token_id').fetchall()

    def test_token_repeated_refresh_compacts_and_reverses(self):
        self.c.execute(f'INSERT INTO {TABLE} VALUES(%s,1,\'baseline\')',(portfolio.A,))
        before=self.token_rows();self.capture()
        for n in range(20):
            with self.c.transaction():
                self.c.execute(f'DELETE FROM {TABLE}')
                self.c.execute(f'INSERT INTO {TABLE} VALUES(%s,%s,\'fresh\')',(portfolio.A,n+2))
            self.assertEqual(len(self.undo()),1)
            self.assert_bytes()
        self.capture(False);serving.reverse_projection(self.c)
        self.assertEqual(self.token_rows(),before);self.assertEqual(self.undo(),[]);self.assert_bytes()

    def test_token_net_zero_and_cross_table_identity(self):
        self.capture();self.add(owner=portfolio.A,token=portfolio.B)
        self.c.execute(f'INSERT INTO {TABLE} VALUES(%s,1,NULL)',(portfolio.A,))
        self.c.execute(f'DELETE FROM {TABLE}')
        self.assertEqual(len(self.undo()),1)
        self.assertEqual(self.undo()[0]['table_name'],portfolio.TABLE)
        self.assert_bytes();self.reverse([])

    def test_token_key_move_preserves_raw_order(self):
        self.c.execute(f'INSERT INTO {TABLE} VALUES(%s,1,NULL)',(portfolio.A,))
        before=self.token_rows();self.capture()
        self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.c.execute(f'UPDATE {TABLE} SET token_id=%s',(portfolio.B,))
        self.c.execute(f'UPDATE {TABLE} SET balance=3')
        self.assertEqual(len(self.undo()),3)
        self.capture(False);serving.reverse_projection(self.c)
        self.assertEqual(self.token_rows(),before);self.assert_bytes()

    def test_token_foreign_key_disables_compaction(self):
        self.c.execute(f'CREATE TABLE token_child(id int PRIMARY KEY, token_id bytea REFERENCES {TABLE}(token_id))')
        self.capture()
        self.c.execute(f'INSERT INTO {TABLE} VALUES(%s,1,NULL)',(portfolio.A,))
        self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.assertEqual(len(self.undo()),2)
        self.assertTrue(all(r['compaction_key'] is None for r in self.undo()))
        self.capture(False);serving.reverse_projection(self.c)
        self.assertEqual(self.token_rows(),[]);self.assert_bytes()

    def test_token_rollback_and_reapply_preserve_raw_history_order(self):
        self.capture()
        self.c.execute(f'INSERT INTO {TABLE} VALUES(%s,1,NULL)',(portfolio.A,))
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/011_serving_bank_key.sql').read_text())
        self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.c.execute(f'UPDATE {TABLE} SET balance=1')
        before=self.undo()
        self.c.execute(UPGRADE.read_text())
        after=self.undo()
        for row in before:row['compaction_key']=None
        self.assertEqual(after,before)
        self.c.execute(f'UPDATE {TABLE} SET balance=3')
        self.capture(False);serving.reverse_projection(self.c)
        self.assertEqual(self.token_rows(),[]);self.assertEqual(self.undo(),[]);self.assert_bytes()

if __name__=='__main__':unittest.main()
