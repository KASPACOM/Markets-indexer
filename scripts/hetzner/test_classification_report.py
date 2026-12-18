"""Conservative triage and read-only bounded PostgreSQL report tests."""
import copy
import os
import unittest
import uuid
from classification_report import classify, collect, COINBASE
from classification_parents import Parents

BODY = {'version': 0, 'transaction_id': 'ab'*32, 'is_accepted': True,
        'subnetwork_id': '00'*20, 'payload': '',
        'accepting_block_hash': 'cd'*32, 'accepting_block_blue_score': 100, 'accepting_block_time': 1000,
        'inputs': [{'previous_outpoint_hash': 'ef'*32, 'previous_outpoint_index': '0', 'previous_outpoint_script': '20'+'11'*32+'ac', 'signature_script': '41'+'22'*65}],
        'outputs': [{'script_public_key': '20'+'33'*32+'ac'}]}


class Classification(unittest.TestCase):
    def test_plain_shape_is_candidate_never_retirable(self):
        self.assertEqual(classify(BODY, {}), ('unrelated_candidate', 'plain_shape_requires_dependency_closure'))

    def test_missing_parent_and_non_plain_witness_stay_unknown(self):
        for field in ('previous_outpoint_script', 'signature_script'):
            body = copy.deepcopy(BODY)
            del body['inputs'][0][field]
            self.assertEqual(classify(body, {})[0], 'unknown')

    def test_later_input_binding_is_kept(self):
        body = copy.deepcopy(BODY)
        body['inputs'].append(dict(body['inputs'][0], covenant_id='aa'))
        self.assertEqual(classify(body, {})[0], 'relevant')

    def test_effects_and_pending_decode_override_plain_shape(self):
        self.assertEqual(classify(BODY, {'semantic': True})[0], 'relevant')
        self.assertEqual(classify(BODY, {'pending': True})[0], 'unknown')

    def test_malformed_and_unsupported_stay_unknown(self):
        for body in [None, [], {}, dict(BODY, version=True), dict(BODY, version=1),
                     dict(BODY, transaction_id='bad'), dict(BODY, is_accepted=False),
                     dict(BODY, outputs=[]), dict(BODY, payload='abcd'), dict(BODY, _direct_sync=True)]:
            self.assertEqual(classify(body, {})[0], 'unknown', body)

    def test_malformed_acceptance_and_parent_identity_are_unknown(self):
        for field in ('accepting_block_hash', 'accepting_block_blue_score', 'accepting_block_time'):
            body = copy.deepcopy(BODY)
            del body[field]
            self.assertEqual(classify(body, {})[0], 'unknown')
        for index in ('-1', '00', True, '2147483648', None):
            body = copy.deepcopy(BODY)
            body['inputs'][0]['previous_outpoint_index'] = index
            self.assertEqual(classify(body, {})[0], 'unknown')

    def test_coinbase_version_one_is_distinct_from_native_version_one(self):
        coinbase = dict(BODY, version=1, subnetwork_id=COINBASE, inputs=[], payload='abcd')
        self.assertEqual(classify(coinbase, {})[0], 'unrelated_candidate')
        self.assertEqual(classify(dict(coinbase, inputs=BODY['inputs']), {})[0], 'unknown')
        self.assertEqual(classify(dict(BODY, version=1), {})[0], 'unknown')
        self.assertEqual(classify(dict(coinbase, outputs=[{'covenant_id': 'aa'}]), {})[0], 'relevant')

    def test_bounds_and_unbound_resume_rejected_before_connection(self):
        for kwargs in [{'limit': 0}, {'limit': 257}, {'max_bytes': 0}, {'seconds': 31}, {'after': (1, 0)}]:
            with self.assertRaises(ValueError):
                collect(None, **kwargs)


@unittest.skipUnless(os.environ.get('SHADOW_TEST_ADMIN_DSN'), 'requires isolated PostgreSQL admin DSN')
class Database(unittest.TestCase):
    def setUp(self):
        import psycopg
        from psycopg import sql
        from psycopg.types.json import Jsonb
        self.psycopg = psycopg
        self.admin = psycopg.connect(os.environ['SHADOW_TEST_ADMIN_DSN'], autocommit=True)
        self.name = 'classification_'+uuid.uuid4().hex
        self.admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.name)))
        self.c = psycopg.connect(os.environ['SHADOW_TEST_ADMIN_DSN'], dbname=self.name, autocommit=True)
        self.c.execute("CREATE SCHEMA shadow_v2; CREATE TABLE shadow_v2.identity(instance_id uuid,network text); CREATE TABLE shadow_v2.plans(id bigint PRIMARY KEY,status text,created_at timestamptz); CREATE TABLE shadow_v2.steps(plan_id bigint,ordinal bigint,kind text,evidence jsonb,PRIMARY KEY(plan_id,ordinal)); CREATE TABLE shadow_v2.acceptance_events(plan_id bigint,cursor bigint,kind text,txid bytea,block_hash bytea); CREATE TABLE shadow_v2.undo(plan_id bigint,cursor bigint,table_name text); CREATE TABLE covenant_actions(txid bytea); CREATE TABLE covenant_utxos(txid bytea); CREATE TABLE covenants(genesis_txid bytea); CREATE TABLE indexer_deferred_decodes(txid bytea,status text)")
        self.instance = str(uuid.uuid4())
        self.c.execute('INSERT INTO shadow_v2.identity VALUES(%s,%s)', (self.instance, 'testnet-10'))
        self.c.execute("INSERT INTO shadow_v2.plans VALUES(1,'completed',now()-interval '8 days')")
        for ordinal in range(3):
            self.c.execute("INSERT INTO shadow_v2.steps VALUES(1,%s,'apply',%s)", (ordinal, Jsonb(BODY)))

    def tearDown(self):
        from psycopg import sql
        self.c.close()
        self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.name)))
        self.admin.close()

    def test_paging_is_read_only_and_never_grants_deletion(self):
        a = collect(self.c, limit=2)
        b = collect(self.c, after=tuple(a['next_cursor']), expected_instance=self.instance)
        self.assertEqual((a['examined_steps'], b['examined_steps']), (2, 1))
        self.assertEqual(a['candidates_older_than_seven_processing_days'], 2)
        self.assertFalse(a['deletion_authorized'])
        self.assertFalse(a['dependency_closure_checked'])
        self.assertEqual(a['retirable_records'], 0)
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.steps').fetchone()[0], 3)
        self.assertNotIn(BODY['transaction_id'], str(a))

    def test_database_enforces_read_only_transaction(self):
        class Probe:
            def transaction(inner): return self.c.transaction()
            def execute(inner, query, *args):
                if query.startswith('SELECT instance_id'):
                    self.c.execute('DELETE FROM shadow_v2.steps')
                return self.c.execute(query, *args)
        with self.assertRaises(self.psycopg.errors.ReadOnlySqlTransaction):
            collect(Probe())
        self.assertEqual(self.c.execute('SELECT count(*) FROM shadow_v2.steps').fetchone()[0], 3)

    def test_wrong_dataset_rejected(self):
        with self.assertRaises(ValueError):
            collect(self.c, expected_instance=str(uuid.uuid4()))

    def test_size_cap_skips_loading_and_byte_budget_preserves_cursor(self):
        a = collect(self.c, max_body_bytes=1, max_bytes=1)
        self.assertEqual(a['reasons'], {'body_exceeds_inspection_limit': 3})
        self.assertEqual(a['loaded_body_bytes'], 0)
        size = self.c.execute('SELECT octet_length(evidence::text) FROM shadow_v2.steps LIMIT 1').fetchone()[0]
        b = collect(self.c, max_body_bytes=size, max_bytes=size)
        self.assertEqual(b['examined_steps'], 1)
        self.assertEqual(b['next_cursor'], [1, 0])
        self.assertEqual(b['stop_reason'], 'byte_budget')

    def test_public_effect_and_pending_records_are_retained(self):
        self.c.execute('INSERT INTO covenant_utxos VALUES(%s)', (bytes.fromhex(BODY['transaction_id']),))
        a = collect(self.c)
        self.assertEqual(a['categories'], {'relevant': 3})
        self.c.execute('DELETE FROM covenant_utxos')
        self.c.execute("INSERT INTO indexer_deferred_decodes VALUES(%s,'pending')", (bytes.fromhex(BODY['transaction_id']),))
        self.assertEqual(collect(self.c)['categories'], {'unknown': 3})

    def test_non_apply_and_unfinished_plan_are_not_candidates(self):
        self.c.execute("UPDATE shadow_v2.steps SET kind='remove' WHERE ordinal=0")
        self.c.execute("UPDATE shadow_v2.plans SET status='applying'")
        report = collect(self.c)
        self.assertEqual(report['reasons'], {'non_apply_step': 1, 'unfinished_plan': 2})

    def add_parent(self):
        from psycopg.types.json import Jsonb
        body = dict(BODY, version=1, transaction_id='ef'*32, subnetwork_id=COINBASE,
                    inputs=[], outputs=[{'index': 0, 'amount': 100, 'script_public_key': '20'+'11'*32+'ac'}])
        self.c.execute("INSERT INTO shadow_v2.plans VALUES(0,'completed',now()-interval '8 days')")
        self.c.execute("INSERT INTO shadow_v2.steps VALUES(0,0,'apply',%s)", (Jsonb(body),))
        self.c.execute("INSERT INTO shadow_v2.acceptance_events VALUES(0,0,'accepted',%s,%s)", (bytes.fromhex('ef'*32),bytes.fromhex('cd'*32)))
        self.c.execute("UPDATE shadow_v2.steps SET evidence=evidence#-'{inputs,0,previous_outpoint_script}' WHERE plan_id=1")

    def parent_report(self, **kwargs):
        return collect(self.c,after=(0,0),expected_instance=self.instance,resolve_parents=True,**kwargs)

    def test_retained_parent_resolves_without_database_mutation(self):
        self.add_parent()
        report=self.parent_report()
        self.assertEqual(report['categories'], {'unrelated_candidate': 3})
        self.assertEqual(report['parent_inputs_resolved'], 3)
        self.assertEqual(report['retirable_records'], 0)
        self.assertIsNone(self.c.execute("SELECT evidence#>'{inputs,0,previous_outpoint_script}' FROM shadow_v2.steps WHERE plan_id=1 LIMIT 1").fetchone()[0])

    def test_removed_parent_stays_unknown(self):
        self.add_parent()
        self.c.execute("INSERT INTO shadow_v2.acceptance_events VALUES(2,0,'removed',NULL,%s)",(bytes.fromhex('cd'*32),))
        self.assertEqual(self.parent_report()['reasons'], {'parent_acceptance_not_current':3})

    def test_parent_contract_output_is_relevant(self):
        self.add_parent()
        self.c.execute("UPDATE shadow_v2.steps SET evidence=jsonb_set(evidence,'{outputs,0,covenant_id}','\"aa\"') WHERE plan_id=0")
        self.assertEqual(self.parent_report()['categories'], {'relevant':3})

    def test_parent_receipt_mismatch_and_absence_stay_unknown(self):
        self.add_parent()
        self.c.execute("UPDATE shadow_v2.steps SET evidence=jsonb_set(evidence,'{transaction_id}','null') WHERE plan_id=0")
        self.assertEqual(self.parent_report()['reasons'], {'parent_receipt_mismatch':3})
        self.c.execute('DELETE FROM shadow_v2.acceptance_events')
        self.assertEqual(self.parent_report()['reasons'], {'parent_not_retained':3})

    def test_parent_byte_time_and_lookup_budgets(self):
        self.add_parent()
        resolver=Parents(self.c,max_lookups=1)
        _,reason=resolver.hydrate(BODY,(1,0),0,1024*1024)
        self.assertEqual(reason,'parent_byte_budget')
        _,reason=resolver.hydrate(BODY,(1,0),1024*1024,1024*1024)
        self.assertEqual(reason,'parent_lookup_budget')
        self.assertEqual(resolver.lookups,1)
        self.assertEqual(resolver.loaded_bytes,0)
        _,reason=Parents(self.c,deadline=0).hydrate(BODY,(1,0),1024*1024,1024*1024)
        self.assertEqual(reason,'parent_time_budget')

    def test_equivalent_parent_script_encodings_remain_candidates(self):
        from psycopg.types.json import Jsonb
        self.add_parent()
        plain = BODY['inputs'][0]['previous_outpoint_script']
        for supplied, retained in [(plain, '0000'+plain), ('0000'+plain, plain),
                                   ('0000'+plain.upper(), plain),
                                   (plain, '0000'+plain.upper()),
                                   (plain.upper(), plain.upper())]:
            with self.subTest(supplied=supplied, retained=retained):
                self.c.execute("UPDATE shadow_v2.steps SET evidence=jsonb_set(evidence,'{inputs,0,previous_outpoint_script}',%s) WHERE plan_id=1", (Jsonb(supplied),))
                self.c.execute("UPDATE shadow_v2.steps SET evidence=jsonb_set(evidence,'{outputs,0,script_public_key}',%s) WHERE plan_id=0", (Jsonb(retained),))
                report = self.parent_report()
                self.assertEqual(report['categories'], {'unrelated_candidate': 3})
                self.assertEqual(report['parent_inputs_resolved'], 3)
                self.assertEqual(report['retirable_records'], 0)
                self.assertEqual(self.c.execute("SELECT evidence#>>'{inputs,0,previous_outpoint_script}' FROM shadow_v2.steps WHERE plan_id=1 LIMIT 1").fetchone()[0], supplied)

    def test_parent_script_conflict_and_wrong_output_index(self):
        self.add_parent()
        resolver=Parents(self.c)
        _,reason=resolver.hydrate(dict(BODY, inputs=[dict(BODY['inputs'][0],previous_outpoint_script='000020'+'44'*32+'ac')]),(1,0),1024*1024,1024*1024)
        self.assertEqual(reason,'parent_script_conflict')
        self.c.execute("UPDATE shadow_v2.steps SET evidence=jsonb_set(evidence,'{outputs,0,index}','1') WHERE plan_id=0")
        self.assertEqual(self.parent_report()['reasons'], {'parent_output_index_mismatch':3})


if __name__ == '__main__':
    unittest.main()
