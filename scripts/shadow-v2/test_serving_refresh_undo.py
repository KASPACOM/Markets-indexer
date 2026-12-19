"""Repeated market/order refreshes retain reversible bounded net effects."""
import unittest
import serving
import test_serving_token_undo as token


class RefreshUndo(token.TokenUndo):
    def setUp(self):
        super().setUp()
        self.tables = [('kcc20_market_summaries','token_id','bytea',bytes(32)),
                       ('kcc20_owner_orders','order_id','text','tx:0'),
                       ('kcc20_projection_state','name','text','market')]
        for table,key,kind,_ in self.tables:
            self.c.execute(f'CREATE TABLE {table}({key} {kind} PRIMARY KEY, balance numeric NOT NULL)')
            self.c.execute(f'CREATE TRIGGER fence BEFORE INSERT OR UPDATE OR DELETE ON {table} FOR EACH STATEMENT EXECUTE FUNCTION shadow_v2.guard_statement()')
            self.c.execute(f'CREATE TRIGGER capture AFTER INSERT OR UPDATE OR DELETE ON {table} FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_write()')
        self.c.execute(serving.REFRESH_UNDO_SQL.read_text())

    def test_refreshes_keep_one_effect_and_reverse_balances_and_orders(self):
        for table,key,_,value in self.tables:
            self.c.execute(f'INSERT INTO {table} VALUES(%s,10)',(value,))
        self.capture()
        for n in range(25):
            for table,key,_,value in self.tables:
                self.c.execute(f'DELETE FROM {table}')
                self.c.execute(f'INSERT INTO {table} VALUES(%s,%s)',(value,n+11))
            self.assertEqual(len(self.undo()),3)
            self.assert_bytes()
        self.capture(False)
        serving.reverse_projection(self.c)
        for table,_,_,_ in self.tables:
            self.assertEqual(self.c.execute(f'SELECT balance FROM {table}').fetchone()['balance'],10)
        self.assertEqual(self.undo(),[])
        self.assert_bytes()

    def test_fk_disables_order_compaction(self):
        self.c.execute('CREATE TABLE order_child(id int PRIMARY KEY,order_id text REFERENCES kcc20_owner_orders(order_id))')
        self.capture()
        self.c.execute("INSERT INTO kcc20_owner_orders VALUES('x',1)")
        self.c.execute("UPDATE kcc20_owner_orders SET balance=2")
        self.assertEqual(len(self.undo()),2)
        self.assertTrue(all(r['compaction_key'] is None for r in self.undo()))
        self.capture(False);serving.reverse_projection(self.c)
        self.assertEqual(self.undo(),[])

    def test_nondeterministic_text_equality_disables_compaction(self):
        if not self.c.execute("SELECT 1 FROM pg_collation WHERE collprovider='i' LIMIT 1").fetchone():
            self.skipTest('ICU not installed')
        self.c.execute("CREATE COLLATION nondeterministic_test (provider=icu,locale='und-u-ks-level2',deterministic=false)")
        self.c.execute('ALTER TABLE kcc20_owner_orders ALTER COLUMN order_id TYPE text COLLATE nondeterministic_test')
        self.capture()
        self.c.execute("INSERT INTO kcc20_owner_orders VALUES('a',1)")
        self.c.execute("UPDATE kcc20_owner_orders SET balance=2 WHERE order_id='A'")
        self.assertEqual(len(self.undo()),2)
        self.assertTrue(all(r['compaction_key'] is None for r in self.undo()))
        self.capture(False);serving.reverse_projection(self.c)
        self.assertEqual(self.undo(),[])

    def test_order_key_move_and_upgrade_after_rollback_keep_raw_order(self):
        self.capture()
        self.c.execute("INSERT INTO kcc20_owner_orders VALUES('a',1)")
        self.c.execute("UPDATE kcc20_owner_orders SET order_id='b'")
        self.c.execute(token.UPGRADE.read_text())
        self.c.execute("UPDATE kcc20_owner_orders SET balance=2")
        self.c.execute(serving.REFRESH_UNDO_SQL.read_text())
        self.c.execute("UPDATE kcc20_owner_orders SET balance=3")
        self.capture(False);serving.reverse_projection(self.c)
        self.assertEqual(self.c.execute('SELECT count(*) n FROM kcc20_owner_orders').fetchone()['n'],0)
        self.assert_bytes()


if __name__=='__main__':unittest.main()
