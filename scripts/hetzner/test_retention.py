"""Disposable PostgreSQL retention checks; never points at a runtime database."""
import copy
import os
from pathlib import Path
import unittest
import uuid
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
from retain import unrelated, retire, COINBASE, NATIVE

BODY={'version':0,'subnetwork_id':COINBASE,'inputs':[], 'payload':'ab',
      'outputs':[{'script_public_key':'20'+'11'*32+'ac','covenant':None,'covenant_id':None}]}

class Classification(unittest.TestCase):
    def test_only_proven_plain_outputs_and_inputs_are_eligible(self):
        self.assertTrue(unrelated(BODY))
        for change in [{'version':1},{'subnetwork_id':'unknown'}, {'inputs':[{}]},
                       {'outputs':[{'script_public_key':'aa20'+'11'*32+'87'}]},
                       {'outputs':[dict(BODY['outputs'][0],covenant={'id':'aa'})]}]:
            self.assertFalse(unrelated(dict(BODY,**change)))
        native=dict(BODY,subnetwork_id=NATIVE,payload='',inputs=[{'previous_outpoint_script':'20'+'11'*32+'ac'}])
        self.assertTrue(unrelated(native))
        self.assertFalse(unrelated(dict(native,payload='abcd')))
        self.assertFalse(unrelated(dict(native,inputs=[{}])))

@unittest.skipUnless(os.environ.get('SHADOW_TEST_ADMIN_DSN'),'requires disposable PostgreSQL admin DSN')
class Database(unittest.TestCase):
    def setUp(self):
        self.admin=psycopg.connect(os.environ['SHADOW_TEST_ADMIN_DSN'],autocommit=True)
        self.name='retention_test_'+uuid.uuid4().hex
        self.admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.name)))
        self.c=psycopg.connect(os.environ['SHADOW_TEST_ADMIN_DSN'],dbname=self.name,autocommit=True)
        root=Path(__file__).resolve().parents[2]
        self.c.execute((root/'crates/tn12-indexer-db/shadow-migrations/001_coordination.sql').read_text())
        self.c.execute('CREATE TABLE public.blocks(hash bytea PRIMARY KEY,blue_score bigint)')
        self.c.execute("UPDATE shadow_v2.control SET retained_bytes=1000000")
    def tearDown(self):
        self.c.close()
        self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.name)))
        self.admin.close()
    def add(self,body=BODY,age=8,semantic=False,score=10):
        p=self.c.execute("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,cursor,step_count,evidence_bytes,status,created_at) VALUES(%s,%s,%s,ARRAY['ingestor','projection'],1,1,1000,'completed',clock_timestamp()-make_interval(days=>%s)) RETURNING id",(bytes(32),bytes([score])*32,score,age)).fetchone()[0]
        self.c.execute("INSERT INTO shadow_v2.steps VALUES(%s,0,'apply',%s)",(p,Jsonb(body)))
        self.c.execute("INSERT INTO shadow_v2.undo(plan_id,cursor,table_name,operation,before_row,after_row) VALUES(%s,0,%s,'INSERT',NULL,'{}')",(p,'covenants' if semantic else 'blocks'))
        return p
    def test_retire_preserves_relevant_recent_and_unknown_and_fences_old_plans(self):
        p=self.add(); relevant=self.add(semantic=True,score=11); recent=self.add(age=1,score=12)
        unknown=self.add(body=dict(BODY,version=1),score=13)
        self.assertEqual(retire(self.c,apply=False)['eligible'],1)
        self.assertEqual(retire(self.c,apply=True)['retired'],1)
        self.assertEqual([x[0] for x in self.c.execute('SELECT plan_id FROM shadow_v2.steps ORDER BY plan_id')],[relevant,recent,unknown])
        self.assertEqual(self.c.execute('SELECT plan_id,blue_score FROM shadow_v2.retention_floor').fetchone(),(p,10))
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.undo WHERE plan_id=%s',(relevant,)).fetchone()[0],1)
        with self.assertRaisesRegex(psycopg.Error,'retained recovery boundary'): self.add(score=9)
        self.c.execute('INSERT INTO public.blocks VALUES(%s,9)',(bytes([171])*32,))
        for encoded in ['ab'*32,'AB'*32,'aB'*32]:
            with self.assertRaisesRegex(psycopg.Error,'retained recovery boundary'):
                self.c.execute("INSERT INTO shadow_v2.steps VALUES(%s,1,'remove',%s)",(recent,Jsonb({'hash':encoded})))
    def test_active_plan_or_owner_prevents_cleanup(self):
        p=self.add()
        self.c.execute('UPDATE shadow_v2.control SET active_plan=%s',(p,))
        self.assertEqual(retire(self.c,apply=True)['status'],'busy')
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.steps').fetchone()[0],1)

    def test_semantic_pin_blocks_python_and_database_body_retirement(self):
        plan=self.add()
        self.c.execute(Path(__file__).with_name('retention.sql').read_text())
        self.c.execute('INSERT INTO shadow_v2.semantic_evidence_pins VALUES(%s,0,304)',(plan,))
        self.assertEqual(retire(self.c,apply=False)['eligible'],0)
        self.assertEqual(retire(self.c,apply=True)['retired'],0)
        self.c.execute('UPDATE shadow_v2.retention_floor SET plan_id=%s,blue_score=100',(plan,))
        with self.c.transaction():
            self.c.execute("SET LOCAL shadow_v2.retire_unrelated='on'")
            with self.assertRaisesRegex(psycopg.Error,'append only'):
                with self.c.transaction(): self.c.execute('DELETE FROM shadow_v2.steps WHERE plan_id=%s',(plan,))
    def test_boundary_and_deletions_rollback_together_on_accounting_error(self):
        p=self.add(); self.c.execute('UPDATE shadow_v2.control SET retained_bytes=0')
        with self.assertRaisesRegex(ValueError,'accounting mismatch'): retire(self.c,apply=True)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.steps').fetchone()[0],1)
        self.assertIsNone(self.c.execute("SELECT to_regclass('shadow_v2.retention_floor')").fetchone()[0])
    def test_unknown_first_page_does_not_starve_later_candidates(self):
        self.add(body=dict(BODY,version=1)); self.add(score=11)
        self.assertEqual(retire(self.c,limit=1,apply=True)['retired'],0)
        self.assertEqual(retire(self.c,limit=1,apply=True)['retired'],1)
        self.assertEqual(retire(self.c,limit=1,apply=True)['retired'],0)
    def test_maintenance_marker_cannot_delete_relevant_or_unknown_data(self):
        relevant=self.add(semantic=True); unknown=self.add(body=dict(BODY,version=1),score=11)
        retire(self.c,apply=True)
        self.c.execute('UPDATE shadow_v2.retention_floor SET plan_id=100,blue_score=100')
        with self.c.transaction():
            self.c.execute("SET LOCAL shadow_v2.retire_unrelated='on'")
            for plan in [relevant,unknown]:
                with self.assertRaisesRegex(psycopg.Error,'append only'):
                    with self.c.transaction():
                        self.c.execute('DELETE FROM shadow_v2.steps WHERE plan_id=%s',(plan,))
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.steps').fetchone()[0],2)

    def test_score_floor_and_control_lock_are_independent_database_guards(self):
        plan=self.add()
        self.c.execute(Path(__file__).with_name('retention.sql').read_text())
        self.c.execute('UPDATE shadow_v2.retention_floor SET plan_id=100,blue_score=9')
        with self.c.transaction():
            self.c.execute("SET LOCAL shadow_v2.retire_unrelated='on'")
            with self.assertRaisesRegex(psycopg.Error,'append only'):
                with self.c.transaction():
                    self.c.execute('DELETE FROM shadow_v2.steps WHERE plan_id=%s',(plan,))
        self.c.execute('UPDATE shadow_v2.retention_floor SET blue_score=10')
        other=psycopg.connect(os.environ['SHADOW_TEST_ADMIN_DSN'],dbname=self.name,autocommit=True)
        try:
            with other.transaction():
                other.execute('SELECT * FROM shadow_v2.control FOR UPDATE')
                with self.assertRaises(psycopg.errors.LockNotAvailable):
                    with self.c.transaction():
                        self.c.execute("SET LOCAL lock_timeout='200ms'")
                        self.c.execute("SET LOCAL shadow_v2.retire_unrelated='on'")
                        self.c.execute('DELETE FROM shadow_v2.steps WHERE plan_id=%s',(plan,))
            self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.steps').fetchone()[0],1)
        finally: other.close()

    def test_funding_repair_pins_its_original_source_step(self):
        parent = self.add()
        tid = bytes([170])*32
        self.c.execute("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,txid,block_hash) VALUES(%s,0,'accepted',%s,%s)",(parent,tid,bytes(32)))
        plan = self.c.execute("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,cursor,step_count,evidence_bytes,status) VALUES(%s,%s,20,ARRAY['ingestor','projection'],1,1,1000,'completed') RETURNING id",(bytes(32),bytes(32))).fetchone()[0]
        self.c.execute("INSERT INTO shadow_v2.steps VALUES(%s,0,'funding_repair',%s)",(plan,Jsonb({'parents':[dict(BODY,transaction_id=tid.hex())]})))
        self.assertEqual(retire(self.c,apply=True)['retired'],0)
        self.c.execute('UPDATE shadow_v2.retention_floor SET plan_id=100,blue_score=100')
        with self.c.transaction():
            self.c.execute("SET LOCAL shadow_v2.retire_unrelated='on'")
            with self.assertRaisesRegex(psycopg.Error,'append only'):
                with self.c.transaction():
                    self.c.execute('DELETE FROM shadow_v2.steps WHERE plan_id=%s',(parent,))
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.steps WHERE plan_id=%s',(parent,)).fetchone()[0],1)

    def test_too_short_window_rejected(self):
        with self.assertRaises(ValueError): retire(self.c,days=1,apply=True)

if __name__=='__main__': unittest.main()
