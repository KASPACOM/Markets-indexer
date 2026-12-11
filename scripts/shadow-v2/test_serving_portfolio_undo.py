"""Exact reversal and bounded journal growth for repeated portfolio refreshes."""
import unittest
import psycopg
from psycopg.types.json import Jsonb
import serving
import test_worker_split as fixtures

TABLE='kcc20_owner_portfolio_assets'
MIGRATION=fixtures.ROOT/'crates/tn12-indexer-db/shadow-migrations/009_serving_portfolio_undo.sql'
A,B,C=(bytes([n])*32 for n in (1,2,3))


class PortfolioUndo(unittest.TestCase):
    def setUp(self):
        self.fixture=fixtures.ServingBank('runTest');self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups);self.c=self.fixture.c
        self.c.execute(f'CREATE TABLE {TABLE}(owner_identifier bytea NOT NULL,canonical_token_id bytea NOT NULL,balance numeric NOT NULL,payload text,PRIMARY KEY(owner_identifier,canonical_token_id))')
        self.c.execute(f'CREATE TRIGGER fence BEFORE INSERT OR UPDATE OR DELETE ON {TABLE} FOR EACH STATEMENT EXECUTE FUNCTION shadow_v2.guard_statement()')
        self.c.execute(f'CREATE TRIGGER capture AFTER INSERT OR UPDATE OR DELETE ON {TABLE} FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_write()')
        self.c.execute(MIGRATION.read_text())

    def capture(self,value=True):
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=%s',(value,))

    def add(self,owner=A,token=B,balance=1,payload='value'):
        self.c.execute(f'INSERT INTO {TABLE} VALUES(%s,%s,%s,%s)',(owner,token,balance,payload))

    def data(self):
        return self.c.execute(f'SELECT * FROM {TABLE} ORDER BY owner_identifier,canonical_token_id').fetchall()

    def undo(self):
        return self.c.execute('SELECT * FROM serving_v2.projection_undo ORDER BY id').fetchall()

    def assert_bytes(self):
        counted=self.c.execute('SELECT coalesce(sum(charged_bytes),0) AS bytes FROM serving_v2.projection_undo').fetchone()['bytes']
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'],counted)
        for row in self.undo():
            size=self.c.execute('SELECT coalesce(octet_length(%s::jsonb::text),0)+coalesce(octet_length(%s::jsonb::text),0)+256 AS bytes',
                                (Jsonb(row['before_row']) if row['before_row'] is not None else None,Jsonb(row['after_row']) if row['after_row'] is not None else None)).fetchone()['bytes']
            self.assertEqual(row['charged_bytes'],size)

    def reverse(self,expected):
        self.capture(False);self.assert_bytes();serving.reverse_projection(self.c)
        self.assertEqual(self.data(),expected);self.assertEqual(self.undo(),[]);self.assert_bytes()

    def test_repeated_full_refresh_is_one_net_record_per_current_asset(self):
        self.capture()
        for cycle in range(20):
            with self.c.transaction():
                self.c.execute(f'DELETE FROM {TABLE}')
                for owner in (A,B,C):self.add(owner=owner,balance=cycle+1)
            self.assertEqual(len(self.undo()),3);self.assert_bytes()
        self.assertEqual([r['balance'] for r in self.data()],[20]*3)
        self.reverse([])

    def test_existing_rows_keep_first_before_and_latest_after(self):
        self.add();baseline=self.data();self.capture()
        for cycle in range(5):
            self.c.execute(f'DELETE FROM {TABLE}');self.add(balance=cycle+2)
        self.assertEqual(len(self.undo()),1)
        self.assertEqual(self.undo()[0]['before_row']['balance'],1)
        self.assertEqual(self.undo()[0]['after_row']['balance'],6)
        self.reverse(baseline)

    def test_disappearing_reappearing_and_net_zero_rows_restore_exactly(self):
        self.add();baseline=self.data();self.capture()
        self.c.execute(f'DELETE FROM {TABLE}');self.add(balance=9)
        self.c.execute(f'DELETE FROM {TABLE}');self.assertEqual(len(self.undo()),1)
        self.add();self.assertEqual(self.undo(),[])
        self.c.execute(f'UPDATE {TABLE} SET balance=balance');self.assertEqual(self.undo(),[])
        self.add(owner=C);self.c.execute(f'DELETE FROM {TABLE} WHERE owner_identifier=%s',(C,))
        self.assertEqual(self.undo(),[]);self.reverse(baseline)

    def test_each_replacement_has_fresh_id_for_effect_cursor(self):
        self.capture();self.add();cursor=self.undo()[-1]['id']
        self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.assertGreater(self.undo()[-1]['id'],cursor)
        self.assertEqual(len(self.undo()),1);self.reverse([])

    def test_key_change_breaks_old_and_new_key_compaction_chains(self):
        self.capture();self.add()
        self.c.execute(f'UPDATE {TABLE} SET owner_identifier=%s',(C,))
        self.add()  # Identical A image cannot reconnect to the pre-move tag.
        self.c.execute(f'UPDATE {TABLE} SET balance=7')
        self.assertGreater(len(self.undo()),2);self.reverse([])

    def test_old_untagged_history_and_new_compacted_history_reverse_in_order(self):
        old=(fixtures.ROOT/'crates/tn12-indexer-db/shadow-migrations/004_serving_bank.sql').read_text()
        function=old.split('CREATE FUNCTION shadow_v2.guard_write()',1)[1].split('CREATE FUNCTION shadow_v2.reject_truncate()',1)[0]
        self.c.execute('CREATE OR REPLACE FUNCTION shadow_v2.guard_write()'+function)
        self.capture();self.add();self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.c.execute(MIGRATION.read_text())
        for n in range(3,8):self.c.execute(f'UPDATE {TABLE} SET balance=%s',(n,))
        self.assertEqual(len(self.undo()),3);self.reverse([])

    def test_extra_unique_index_is_barrier_even_when_later_removed(self):
        self.capture();self.add();self.c.execute(f'CREATE UNIQUE INDEX unique_payload ON {TABLE}(payload)')
        self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.assertTrue(all(r['compaction_key'] is None for r in self.undo()))
        self.c.execute('DROP INDEX unique_payload');self.c.execute(f'UPDATE {TABLE} SET balance=3')
        self.assertEqual(len(self.undo()),3);self.reverse([])

    def test_exclusion_and_wrong_primary_key_shapes_do_not_compact(self):
        self.c.execute(f'ALTER TABLE {TABLE} ADD EXCLUDE USING btree(payload WITH =)')
        self.capture();self.add();self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.assertTrue(all(r['compaction_key'] is None for r in self.undo()));self.reverse([])
        self.c.execute(f'ALTER TABLE {TABLE} DROP CONSTRAINT {TABLE}_payload_excl')
        self.c.execute(f'ALTER TABLE {TABLE} DROP CONSTRAINT {TABLE}_pkey, ADD PRIMARY KEY(canonical_token_id,owner_identifier)')
        self.capture();self.add();self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.assertEqual(len(self.undo()),2);self.reverse([])

    def test_incoming_fk_preserves_delete_event_for_impact_cursor(self):
        self.capture();self.add();cursor=self.undo()[-1]['id']
        self.c.execute(f'CREATE TABLE ref(owner bytea,token bytea,FOREIGN KEY(owner,token) REFERENCES {TABLE}(owner_identifier,canonical_token_id))')
        self.c.execute(f'DELETE FROM {TABLE}')
        self.assertEqual(len(self.undo()),2);self.assertGreater(self.undo()[-1]['id'],cursor)
        self.assertTrue(all(r['compaction_key'] is None for r in self.undo()));self.reverse([])

    def test_outgoing_fk_keeps_each_event(self):
        self.c.execute('CREATE TABLE token(id bytea PRIMARY KEY)');self.c.execute('INSERT INTO token VALUES(%s)',(B,))
        self.c.execute(f'ALTER TABLE {TABLE} ADD FOREIGN KEY(canonical_token_id) REFERENCES token(id)')
        self.capture();self.add();self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.assertEqual(len(self.undo()),2);self.reverse([])

    def test_other_tables_never_compact(self):
        self.capture();self.c.execute("INSERT INTO parent VALUES(1,'first')")
        self.c.execute("UPDATE parent SET value='second'")
        self.assertEqual(len(self.undo()),2);self.assertTrue(all(r['compaction_key'] is None for r in self.undo()))
        self.reverse([]);self.assertEqual(self.c.execute('SELECT * FROM parent').fetchall(),[])

    def test_preimage_mismatch_aborts_projection_transaction(self):
        self.capture();self.add();self.c.execute("UPDATE serving_v2.projection_undo SET after_row=jsonb_set(after_row,'{balance}','999')")
        before=self.undo();data=self.data()
        with self.assertRaisesRegex(psycopg.Error,'portfolio undo preimage mismatch'):
            self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.assertEqual(self.undo(),before);self.assertEqual(self.data(),data)

    def test_mid_refresh_failure_rolls_back_rows_undo_and_accounting(self):
        self.capture();self.add();before=self.undo();data=self.data()
        with self.assertRaises(psycopg.errors.UniqueViolation):
            with self.c.transaction():
                self.c.execute(f'DELETE FROM {TABLE}');self.add(balance=9);self.add(balance=10)
        self.assertEqual(self.undo(),before);self.assertEqual(self.data(),data);self.assert_bytes();self.reverse([])

    def test_combined_row_over_bound_keeps_both_valid_raw_events(self):
        large='z'*(5*1024*1024)
        self.add(payload=large);baseline=self.data();self.capture()
        self.c.execute(f'UPDATE {TABLE} SET payload=%s',('small',))
        self.c.execute(f'UPDATE {TABLE} SET payload=%s',(large+'tail',))
        self.assertEqual(len(self.undo()),2)
        self.assertTrue(all(r['compaction_key'] is None for r in self.undo()));self.reverse(baseline)

    def test_raw_row_and_total_byte_budgets_remain_atomic(self):
        self.add(payload='z'*(5*1024*1024));data=self.data();self.capture()
        with self.assertRaisesRegex(psycopg.Error,'row exceeds byte budget'):
            self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.assertEqual(self.data(),data);self.assertEqual(self.undo(),[]);self.assert_bytes()
        self.c.execute('UPDATE serving_v2.bank SET projection_bytes=134217728')  # Simulate exhausted retained budget.
        with self.assertRaises(psycopg.errors.CheckViolation):self.add(owner=C)
        self.assertEqual(self.data(),data);self.assertEqual(self.undo(),[])
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'],134217728)

    def test_sealed_and_wrong_epoch_writes_do_not_change_journal(self):
        self.capture();self.add();before=self.undo()
        for setting in ('building=false','build_epoch=1'):
            self.c.execute('UPDATE serving_v2.bank SET '+setting)
            with self.assertRaisesRegex(psycopg.Error,'sealed'):self.c.execute(f'UPDATE {TABLE} SET balance=2')
            self.assertEqual(self.undo(),before)
            self.c.execute('UPDATE serving_v2.bank SET building=true,build_epoch=0')
        self.reverse([])

    def test_reapplication_is_a_tag_barrier_without_changing_history(self):
        self.capture();self.add();before=self.undo();self.c.execute(MIGRATION.read_text())
        after=self.undo();self.assertEqual(len(after),len(before))
        for row in before:row['compaction_key']=None
        self.assertEqual(after,before);self.assert_bytes()
        self.c.execute(f'UPDATE {TABLE} SET balance=2');self.assertEqual(len(self.undo()),2);self.reverse([])

    def test_rollback_old_capture_then_reapply_does_not_merge_across_old_writes(self):
        self.capture();self.add()
        old=(fixtures.ROOT/'crates/tn12-indexer-db/shadow-migrations/004_serving_bank.sql').read_text()
        function=old.split('CREATE FUNCTION shadow_v2.guard_write()',1)[1].split('CREATE FUNCTION shadow_v2.reject_truncate()',1)[0]
        self.c.execute('CREATE OR REPLACE FUNCTION shadow_v2.guard_write()'+function)
        self.c.execute(f'UPDATE {TABLE} SET balance=2')
        self.c.execute(f'UPDATE {TABLE} SET balance=1')  # Matches the older tagged after-image.
        self.c.execute(MIGRATION.read_text())
        self.c.execute(f'UPDATE {TABLE} SET balance=3')
        self.assertEqual(len(self.undo()),4);self.reverse([])

    def test_caught_reverse_failure_preserves_net_records_and_role(self):
        self.capture();self.add();self.c.execute(f'UPDATE {TABLE} SET balance=2');self.capture(False)
        self.c.execute(f'UPDATE {TABLE} SET balance=3');before=self.undo();data=self.data()
        with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):serving.reverse_projection(self.c)
        self.assertEqual(self.undo(),before);self.assertEqual(self.data(),data);self.assert_bytes()
        self.assertEqual(self.c.execute('SHOW session_replication_role').fetchone()['session_replication_role'],'origin')
        self.c.execute(f'UPDATE {TABLE} SET balance=2');self.reverse([])


if __name__=='__main__':unittest.main()
