"""Configuration handoff must preserve real serving replay preimage checks."""
import unittest
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from test_worker_split import WorkerSplit, ServingBank
from repair_capacity_handoff import repair

OLD=21474836480
NEW=9223372036854775807
TABLE='indexer_deferred_decode_capacity'

class Handoff(unittest.TestCase):
    def setUp(self):
        self.source=WorkerSplit();self.source.setUp();self.addCleanup(self.source.doCleanups)
        self.bank=ServingBank();self.bank.setUp();self.addCleanup(self.bank.doCleanups)
        self.s,self.b=self.source.c,self.bank.c
        self.instance=str(self.source.scalar('SELECT instance_id FROM shadow_v2.identity'))
        schema='CREATE TABLE indexer_deferred_decode_capacity(singleton boolean PRIMARY KEY,byte_limit bigint,generation bigint,pending_count bigint,retained_bytes bigint)'
        self.s.execute(schema);self.b.execute(schema)
        self.before=dict(singleton=True,byte_limit=OLD,generation=0,pending_count=0,retained_bytes=0)
        self.after={**self.before,'byte_limit':NEW}
        self.b.execute('INSERT INTO indexer_deferred_decode_capacity SELECT * FROM jsonb_populate_record(NULL::indexer_deferred_decode_capacity,%s)',(Jsonb(self.before),))
        self.s.execute('INSERT INTO indexer_deferred_decode_capacity SELECT * FROM jsonb_populate_record(NULL::indexer_deferred_decode_capacity,%s)',(Jsonb(self.after),))
        self.s.execute('SELECT shadow_v2.install_guards()')
        epoch,plan=self.source.begin()
        with self.s.transaction():
            self.s.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
            self.s.execute('UPDATE indexer_deferred_decode_capacity SET generation=1,pending_count=1,retained_bytes=10')
        self.source.finish(epoch,plan)
        self.s.execute("UPDATE shadow_v2.serving SET bank='b'")
        self.b.execute('UPDATE serving_v2.bank SET instance_id=%s',(self.instance,))
        self.s.row_factory=dict_row
        self.event=self.s.execute('SELECT id,table_name,before_row,after_row FROM shadow_v2.undo WHERE table_name=%s',(TABLE,)).fetchone()
    def run_repair(self):return repair(self.s,self.b,self.instance,OLD,NEW,'a')
    def test_exact_failure_repaired_without_moving_cursor_then_normal_replay(self):
        with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):self.bank.page([self.event])
        state=self.b.execute('SELECT * FROM serving_v2.bank').fetchone()
        result=self.run_repair()
        self.assertEqual(result['after'],self.after)
        self.assertEqual(self.b.execute('SELECT * FROM serving_v2.bank').fetchone(),state)
        self.bank.page([self.event])
        self.assertEqual(self.b.execute('SELECT * FROM indexer_deferred_decode_capacity').fetchone(),self.event['after_row'])
        self.assertEqual(self.b.execute('SELECT delta_cursor FROM serving_v2.bank').fetchone()['delta_cursor'],self.event['id'])
    def test_requested_bank_must_match_connection(self):
        with self.assertRaisesRegex(ValueError,'requested bank'):
            repair(self.s,self.b,self.instance,OLD,NEW,'b')
        self.assertEqual(self.b.execute('SELECT byte_limit FROM indexer_deferred_decode_capacity').fetchone()['byte_limit'],OLD)
    def test_accounting_difference_remains_rejected(self):
        self.b.execute('UPDATE indexer_deferred_decode_capacity SET pending_count=9')
        with self.assertRaisesRegex(ValueError,'accounting differs'):self.run_repair()
        self.assertEqual(self.b.execute('SELECT byte_limit FROM indexer_deferred_decode_capacity').fetchone()['byte_limit'],OLD)
        with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):self.bank.page([self.event])
    def test_selected_or_sealed_bank_refused(self):
        self.s.execute("UPDATE shadow_v2.serving SET bank='a'")
        with self.assertRaisesRegex(ValueError,'selected bank'):self.run_repair()
        self.s.execute("UPDATE shadow_v2.serving SET bank='b'")
        self.b.execute('UPDATE serving_v2.bank SET building=false,verified=true')
        with self.assertRaisesRegex(ValueError,'unsealed'):self.run_repair()
    def test_identity_and_source_configuration_are_checked(self):
        with self.assertRaisesRegex(ValueError,'wrong DEV source'):repair(self.s,self.b,'wrong',OLD,NEW,'a')
        with self.assertRaisesRegex(ValueError,'source capacity changed'):repair(self.s,self.b,self.instance,OLD,NEW-1,'a')
    def test_retained_event_required_and_guard_checks_stay_enabled(self):
        self.b.execute("UPDATE serving_v2.bank SET sequence=1")
        with self.assertRaisesRegex(ValueError,'no immediate retained'):self.run_repair()
        self.assertEqual(self.b.execute('SELECT byte_limit FROM indexer_deferred_decode_capacity').fetchone()['byte_limit'],OLD)

if __name__=='__main__':unittest.main(defaultTest='Handoff')
