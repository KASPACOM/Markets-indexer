"""Incremental FK proofs must agree with forced PostgreSQL validation."""
import unittest
from unittest.mock import patch

import psycopg
from psycopg.types.json import Jsonb

import foreign_keys as fk
import serving
import test_worker_split as fixtures


class ForeignKeyImpact(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.ServingBank('runTest')
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.c = self.fixture.c
        self.c.execute('CREATE INDEX child_parent_lookup ON child(parent_id)')
        self.fixture.delta(1,'parent',None,{'id':1,'value':'a'})
        self.fixture.delta(2,'child',None,{'id':1,'parent_id':1})
        serving.verify_constraints(self.c)

    def proof(self):
        return fk.Impact(fk.catalog(self.c))

    def apply(self, proof, table, before, after):
        self.c.execute('SELECT serving_v2.apply_row(%s,%s,%s)',
                       (table,Jsonb(before) if before is not None else None,
                        Jsonb(after) if after is not None else None))
        proof.observe(table,before,after)

    def required(self, proof):
        return proof.required(self.c,fk.catalog(self.c))

    def test_insert_and_non_key_parent_update_preserve_validity(self):
        proof=self.proof()
        self.apply(proof,'parent',None,{'id':2,'value':'b'})
        self.apply(proof,'parent',{'id':1,'value':'a'},{'id':1,'value':'changed'})
        self.assertEqual(self.required(proof),[])
        before=fk.catalog(self.c)
        serving.verify_constraints(self.c,proof)
        self.assertEqual(fk.catalog(self.c),before)  # No drop/recreate needed.
        serving.verify_constraints(self.c)  # Full validator agrees.

    def test_deleted_unreferenced_parent_uses_bounded_probe(self):
        self.fixture.delta(3,'parent',None,{'id':2,'value':'b'})
        proof=self.proof()
        self.apply(proof,'parent',{'id':2,'value':'b'},None)
        self.assertTrue(proof.parent_keys[next(iter(proof.parent_keys))])
        self.assertEqual(self.required(proof),[])
        serving.verify_constraints(self.c,proof)
        serving.verify_constraints(self.c)

    def test_parent_delete_or_key_change_with_surviving_child_is_rejected(self):
        for after in (None,{'id':2,'value':'moved'}):
            with self.subTest(after=after):
                # Roll back fixture mutations and the validator's DDL together.
                with self.assertRaises(psycopg.errors.ForeignKeyViolation):
                    with self.c.transaction():
                        proof=self.proof()
                        self.apply(proof,'parent',{'id':1,'value':'a'},after)
                        self.assertEqual(len(self.required(proof)),1)
                        serving.verify_constraints(self.c,proof)
        self.assertEqual(self.c.execute('SELECT count(*) AS n FROM parent').fetchone()['n'],1)

    def test_child_write_is_proven_including_nullable_key(self):
        proof=self.proof()
        self.apply(proof,'child',{'id':1,'parent_id':1},{'id':1,'parent_id':None})
        self.assertEqual(self.required(proof),[])
        serving.verify_constraints(self.c,proof)
        proof=self.proof()
        self.apply(proof,'child',{'id':1,'parent_id':None},{'id':1,'parent_id':999})
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):
            serving.verify_constraints(self.c,proof)

    def test_child_inserts_and_updates_preserve_constraint_identity(self):
        proof=self.proof()
        self.apply(proof,'parent',None,{'id':2,'value':'second'})
        self.apply(proof,'child',None,{'id':2,'parent_id':1})
        self.apply(proof,'child',{'id':1,'parent_id':1},{'id':1,'parent_id':2})
        before=fk.catalog(self.c)
        self.assertEqual(self.required(proof),[])
        serving.verify_constraints(self.c,proof)
        self.assertEqual(fk.catalog(self.c),before)
        serving.verify_constraints(self.c)

    def test_orphan_insert_and_validation_ddl_roll_back_together(self):
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):
            with self.c.transaction():
                proof=self.proof()
                self.apply(proof,'child',None,{'id':2,'parent_id':404})
                self.assertEqual(len(self.required(proof)),1)
                serving.verify_constraints(self.c,proof)
        self.assertIsNone(self.c.execute('SELECT id FROM child WHERE id=2').fetchone())
        serving.verify_constraints(self.c)

    def test_transient_orphan_deleted_before_validation_uses_full_fallback(self):
        proof=self.proof()
        self.apply(proof,'child',None,{'id':2,'parent_id':404})
        self.apply(proof,'child',{'id':2,'parent_id':404},None)
        self.assertEqual(len(self.required(proof)),1)
        serving.verify_constraints(self.c,proof)

    def test_composite_child_keys_use_all_columns_and_simple_null_semantics(self):
        self.c.execute('CREATE TABLE pair(a bigint,b integer,PRIMARY KEY(a,b)); CREATE TABLE pair_child(id integer PRIMARY KEY,a bigint,b integer,FOREIGN KEY(a,b) REFERENCES pair MATCH SIMPLE)')
        self.c.execute('INSERT INTO pair VALUES(1,2),(2,1)')
        proof=self.proof()
        self.apply(proof,'pair_child',None,{'id':1,'a':1,'b':2})
        self.apply(proof,'pair_child',None,{'id':2,'a':404,'b':None})
        self.assertEqual(self.required(proof),[])
        serving.verify_constraints(self.c,proof)
        serving.verify_constraints(self.c)
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):
            with self.c.transaction():
                proof=self.proof()
                self.apply(proof,'pair_child',None,{'id':3,'a':1,'b':1})
                serving.verify_constraints(self.c,proof)

    def test_child_key_byte_budget_and_repeated_key_bound(self):
        proof=self.proof()
        for i in range(fk.PROBE_PAGE_KEYS+1):
            proof.observe('child',None,{'id':i,'parent_id':1})
        self.assertTrue(proof.complete)
        self.assertEqual(self.required(proof),[])
        with patch.object(fk,'MAX_KEY_BYTES',1):
            proof=self.proof()
            proof.observe('child',None,{'id':2,'parent_id':1})
        self.assertTrue(proof.complete)
        self.assertEqual(proof.key_bytes, 0)
        self.assertEqual(len(self.required(proof)),1)

    def test_byte_overflow_keeps_unrelated_constraints_incremental(self):
        self.c.execute('CREATE TABLE other_parent(id integer PRIMARY KEY); CREATE TABLE other_child(id integer PRIMARY KEY,parent_id integer REFERENCES other_parent(id))')
        proof = self.proof()
        with patch.object(fk, 'MAX_KEY_BYTES', 1):
            proof.observe('child', None, {'id': 2, 'parent_id': 1})
        self.assertTrue(proof.complete)
        self.assertEqual(proof.key_bytes, 0)
        self.assertEqual([r['child_table'] for r in self.required(proof)], ['child'])
        # Later invalid work on another table must still be observed.
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):
            with self.c.transaction():
                self.apply(proof, 'other_child', None, {'id': 1, 'parent_id': 999})
                serving.verify_constraints(self.c, proof)
        serving.verify_constraints(self.c)

    def test_overflow_releases_both_maps_and_retains_other_keys(self):
        self.c.execute('CREATE TABLE other_parent(id integer PRIMARY KEY); CREATE TABLE other_child(id integer PRIMARY KEY,parent_id integer REFERENCES other_parent(id))')
        proof = self.proof()
        proof.observe('child', None, {'id': 2, 'parent_id': 1})
        proof.observe('parent', {'id': 42}, None)
        proof.observe('other_child', None, {'id': 1, 'parent_id': 8})
        target = next(r['oid'] for r in proof.constraints if r['child_table'] == 'child')
        other = next(r['oid'] for r in proof.constraints if r['child_table'] == 'other_child')
        retained = sum(len(key.encode()) for key in proof.child_keys[other])
        self.assertTrue(proof.child_keys[target])
        self.assertTrue(proof.parent_keys[target])
        with patch.object(fk, 'MAX_KEY_BYTES', proof.key_bytes):
            proof.observe('child', None, {'id': 3, 'parent_id': 999})
        self.assertTrue(proof.complete)
        self.assertEqual(proof.full, {target})
        self.assertEqual(proof.child_keys[target], {})
        self.assertEqual(proof.parent_keys[target], {})
        self.assertEqual(proof.key_bytes, retained)
        self.assertTrue(proof.child_keys[other])
        proof.observe('child', None, {'id': 4, 'parent_id': 123})
        self.assertEqual(proof.key_bytes, retained)

    def test_changed_child_and_removed_parent_cannot_escape_validation(self):
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):
            with self.c.transaction():
                proof=self.proof()
                self.apply(proof,'child',None,{'id':2,'parent_id':1})
                self.apply(proof,'parent',{'id':1,'value':'a'},None)
                serving.verify_constraints(self.c,proof)

    def test_paged_missing_keys_do_not_revalidate_unrelated_tables(self):
        self.c.execute('CREATE TABLE other_parent(id integer PRIMARY KEY); CREATE TABLE other_child(id integer PRIMARY KEY,parent_id integer REFERENCES other_parent(id))')
        proof = self.proof()
        for i in range(fk.PROBE_PAGE_KEYS+10):
            proof.observe('child', None, {'id': i, 'parent_id': i})
        self.assertTrue(proof.complete)
        self.assertEqual([r['child_table'] for r in self.required(proof)], ['child'])
        self.assertGreater(proof.key_bytes, 0)
        self.assertLess(proof.key_bytes, fk.MAX_KEY_BYTES)
        serving.verify_constraints(self.c, proof)
        # Full fallback must still reject an actual orphan beyond the first page.
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):
            with self.c.transaction():
                proof = self.proof()
                for i in range(fk.PROBE_PAGE_KEYS+1):
                    proof.observe('child', None, {'id': i, 'parent_id': i})
                self.apply(proof, 'child', {'id':1,'parent_id':1}, {'id':1,'parent_id':999})
                serving.verify_constraints(self.c, proof)

    def test_child_missing_fields_and_key_budget_fall_back(self):
        for configure in (
            lambda p:p.observe('child',None,{'id':2}),
        ):
            proof=self.proof();configure(proof)
            self.assertFalse(proof.complete)
            self.assertEqual(len(self.required(proof)),1)

    def test_new_projection_effects_include_cascades_and_fk_errors(self):
        proof=self.proof()
        cursor=self.c.execute('SELECT coalesce(max(id),0) AS n FROM serving_v2.projection_undo').fetchone()['n']
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute('DELETE FROM parent')  # Captures parent and cascaded child.
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        fk.capture_projection_effects(self.c,proof,cursor)
        self.assertTrue({'parent','child'} <= proof.children)
        self.assertEqual(self.required(proof),[])
        serving.verify_constraints(self.c,proof)
        serving.reverse_projection(self.c)
        serving.verify_constraints(self.c)

    def test_new_projection_child_update_cannot_hide_behind_old_undo(self):
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute("UPDATE parent SET value='older overlay'")
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        proof=self.proof()
        cursor=self.c.execute('SELECT max(id) AS n FROM serving_v2.projection_undo').fetchone()['n']
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute('UPDATE child SET parent_id=NULL')
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        fk.capture_projection_effects(self.c,proof,cursor)
        self.assertEqual(proof.children,{'child'})
        self.assertEqual(self.required(proof),[])
        serving.verify_constraints(self.c,proof)

    def test_missing_fields_and_budgets_fall_back_to_full_validation(self):
        for configure in (
            lambda p:p.observe('parent',{'value':'missing id'},None),
        ):
            proof=self.proof();configure(proof)
            self.assertFalse(proof.complete)
            self.assertEqual(len(self.required(proof)),1)
        proof=self.proof()
        with patch.object(fk,'MAX_KEY_BYTES',1):
            proof.observe('parent',{'id':2},None)
        self.assertTrue(proof.complete)
        self.assertEqual(proof.key_bytes, 0)
        self.assertEqual(len(self.required(proof)), 1)

    def test_paged_parent_keys_preserve_other_proofs(self):
        proof=self.proof()
        for i in range(fk.PROBE_PAGE_KEYS+1):
            proof.observe('parent',{'id':i,'value':'x'},None)
        self.assertTrue(proof.complete)
        self.assertEqual(len(self.required(proof)),1)
        self.assertGreater(proof.key_bytes,0)

    def test_schema_change_not_valid_and_missing_index_fall_back(self):
        proof=self.proof()
        self.c.execute('ALTER TABLE child ADD COLUMN extra text')
        self.assertEqual(len(self.required(proof)),1)
        self.c.execute('ALTER TABLE child DROP CONSTRAINT child_parent_id_fkey')
        self.c.execute('ALTER TABLE child ADD CONSTRAINT replacement FOREIGN KEY(parent_id) REFERENCES parent(id) NOT VALID')
        proof=self.proof()
        self.assertFalse(proof.constraints[0]['supported'])
        self.assertEqual(len(self.required(proof)),1)
        serving.verify_constraints(self.c,proof)
        self.c.execute('DROP INDEX child_parent_lookup')
        proof=self.proof();proof.observe('parent',{'id':2},None)
        self.assertEqual(len(self.required(proof)),1)

    def test_match_full_composite_rls_and_cross_type_are_conservative(self):
        self.c.execute('CREATE TABLE pair(a bigint,b integer,PRIMARY KEY(a,b)); CREATE TABLE pair_child(a bigint,b integer,FOREIGN KEY(a,b) REFERENCES pair MATCH FULL)')
        proof=self.proof()
        self.assertTrue(any(not r['supported'] for r in proof.constraints if r['child_table']=='pair_child'))
        self.c.execute('ALTER TABLE child ENABLE ROW LEVEL SECURITY')
        proof=self.proof()
        self.assertTrue(all(not r['supported'] for r in proof.constraints))
        self.c.execute('CREATE TABLE wide(id bigint PRIMARY KEY); CREATE TABLE narrow(id integer REFERENCES wide(id))')
        self.assertFalse(next(r for r in fk.catalog(self.c) if r['child_table']=='narrow')['supported'])

    def test_fence_still_rejects_stale_builder_before_any_skip(self):
        proof=self.proof()
        self.c.execute('UPDATE serving_v2.bank SET build_epoch=1')
        with self.assertRaisesRegex(ValueError,'epoch'):
            serving.verify_constraints(self.c,proof)

    def test_composite_simple_parent_change_requires_full_validation(self):
        self.c.execute('CREATE TABLE pair(a bigint,b integer,PRIMARY KEY(a,b)); CREATE TABLE pair_child(a bigint,b integer,FOREIGN KEY(a,b) REFERENCES pair MATCH SIMPLE)')
        self.c.execute('INSERT INTO pair VALUES(1,2); INSERT INTO pair_child VALUES(1,2),(1,NULL)')
        proof=self.proof()
        constraint=next(r for r in proof.constraints if r['child_table']=='pair_child')
        self.assertTrue(constraint['supported'])
        self.assertFalse(constraint['indexed_probe'])
        proof.observe('pair',{'a':1,'b':2},{'a':1,'b':3})
        self.assertIn(constraint,self.required(proof))
        serving.verify_constraints(self.c,proof)

    def test_bytea_and_text_parent_probes_use_postgres_key_semantics(self):
        for name,kind,value in [('binary_key','bytea',bytes([1,255])),('textual_key','text','quoted\\\\value')]:
            self.c.execute(f'CREATE TABLE {name}(id {kind} PRIMARY KEY); CREATE TABLE {name}_child(id integer PRIMARY KEY,parent_id {kind} REFERENCES {name}); CREATE INDEX ON {name}_child(parent_id)')
            self.c.execute(f'INSERT INTO {name} VALUES(%s)',(value,))
            self.c.execute(f'INSERT INTO {name}_child VALUES(1,%s)',(value,))
            before=self.c.execute(f'SELECT to_jsonb(p) AS value FROM {name} p').fetchone()['value']
            child=self.c.execute(f'SELECT to_jsonb(p) AS value FROM {name}_child p').fetchone()['value']
            proof=self.proof();proof.observe(name+'_child',None,child)
            self.assertEqual(self.required(proof),[])
            serving.verify_constraints(self.c,proof)
            proof=self.proof()
            proof.observe(name,before,None)
            self.assertTrue(any(r['child_table']==name+'_child' for r in self.required(proof)))
            serving.verify_constraints(self.c,proof)
            self.c.execute(f'DELETE FROM {name}_child')
            proof=self.proof();proof.observe(name,before,None)
            self.assertFalse(any(r['child_table']==name+'_child' for r in self.required(proof)))
            serving.verify_constraints(self.c,proof)
            serving.verify_constraints(self.c)

    def test_oversized_projection_page_forces_full_validation(self):
        proof=self.proof()
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute("UPDATE parent SET value=repeat('x',1024)")
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        with patch.object(fk,'MAX_PAGE_BYTES',256):
            fk.capture_projection_effects(self.c,proof,0)
        self.assertFalse(proof.complete)
        self.assertEqual(len(self.required(proof)),1)
        serving.verify_constraints(self.c,proof)

    def test_relation_lock_prevents_unobserved_concurrent_child_write(self):
        proof=self.proof()
        with self.c.transaction():
            fk.lock_relations(self.c,proof.constraints)
            with psycopg.connect(self.fixture.dsn,dbname=self.fixture.name,autocommit=True) as other:
                other.execute("SET lock_timeout='100ms'")
                with self.assertRaises(psycopg.errors.LockNotAvailable):
                    other.execute('UPDATE child SET parent_id=NULL')
            serving.verify_constraints(self.c,proof)

    def test_incompatible_index_collation_does_not_qualify_for_probe(self):
        self.c.execute('CREATE TABLE text_parent(id text PRIMARY KEY); CREATE TABLE text_child(id text REFERENCES text_parent); CREATE INDEX ON text_child(id COLLATE "C")')
        constraint=next(r for r in fk.catalog(self.c) if r['child_table']=='text_child')
        self.assertFalse(constraint['indexed_probe'])
        proof=self.proof();proof.observe('text_parent',{'id':'gone'},None)
        self.assertIn(constraint,self.required(proof))

    def test_many_repeated_effects_keep_complete_bounded_proof(self):
        proof = self.proof()
        for _ in range(9000):
            proof.observe('child', {'id': 1, 'parent_id': 1}, {'id': 1, 'parent_id': 1})
        self.assertTrue(proof.complete)
        self.assertEqual(proof.events, 9000)
        self.assertLess(proof.key_bytes, 100)
        self.assertEqual(self.required(proof), [])
        serving.verify_constraints(self.c, proof)
        serving.verify_constraints(self.c)

    def test_multiple_child_pages_preserve_catalog_and_detect_late_orphan(self):
        proof = self.proof()
        for i in range(2, 270):
            self.apply(proof, 'parent', None, {'id': i, 'value': 'dense'})
            self.apply(proof, 'child', None, {'id': i, 'parent_id': i})
        before = fk.catalog(self.c)
        sizes = []
        connection = self.c
        class RecordingBank:
            def execute(self, query, params):
                sizes.append(len(params[0].obj))
                return connection.execute(query, params)
        self.assertEqual(proof.required(RecordingBank(), before), [])
        self.assertGreaterEqual(len(sizes), 3)
        self.assertLessEqual(max(sizes), fk.PROBE_PAGE_KEYS)
        serving.verify_constraints(self.c, proof)
        self.assertEqual(fk.catalog(self.c), before)
        serving.verify_constraints(self.c)
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):
            with self.c.transaction():
                self.apply(proof, 'child', None, {'id': 999, 'parent_id': 999})
                serving.verify_constraints(self.c, proof)

    def test_multiple_parent_pages_detect_late_surviving_reference(self):
        proof = self.proof()
        for i in range(2, 270):
            proof.observe('parent', {'id': i, 'value': 'old'}, None)
        self.assertEqual(self.required(proof), [])
        proof.observe('parent', {'id': 1, 'value': 'a'}, None)
        self.assertEqual(len(self.required(proof)), 1)
        serving.verify_constraints(self.c, proof)


if __name__=='__main__':
    unittest.main()
