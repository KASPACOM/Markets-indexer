"""Audit regressions on the complete migrated schema; disposable databases only."""
import argparse
import json
import tempfile
from unittest.mock import patch
import snapshot as snapshot_tools
import os
from pathlib import Path
import subprocess
import unittest
import uuid

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.types.json import Jsonb

ROOT = Path(__file__).resolve().parents[2]
DSN = os.environ['SHADOW_TEST_ADMIN_DSN']
H0, H1 = bytes(32), bytes([1]) * 32
CASCADE_QUERY = """
SELECT con.conrelid::regclass::text, con.conname,
       con.confrelid::regclass::text, pg_get_constraintdef(con.oid)
FROM pg_constraint con
JOIN pg_class cl ON cl.oid = con.conrelid
JOIN pg_namespace n ON n.oid = cl.relnamespace
WHERE con.contype = 'f' AND n.nspname = 'public'
  AND (con.confdeltype IN ('c','n','d') OR con.confupdtype IN ('c','n','d'))
"""


class DatabaseSafety(unittest.TestCase):
    def setUp(self):
        self.name = 'markets_safety_' + uuid.uuid4().hex
        self.admin = psycopg.connect(DSN, autocommit=True)
        self.addCleanup(self.admin.close)
        self.admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.name)))
        self.addCleanup(self.drop_database)
        self.c = psycopg.connect(DSN, dbname=self.name, autocommit=True)
        self.addCleanup(self.c.close)
        command = ['psql', '-X', '-q', '-v', 'ON_ERROR_STOP=1', '-d',
                   make_conninfo(DSN, dbname=self.name)]
        for path in sorted((ROOT / 'crates/tn12-indexer-db/migrations').glob('*.sql')):
            command.extend(['-f', str(path)])
        result = subprocess.run(command, capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stderr[-3000:])
        self.c.execute('INSERT INTO blocks VALUES(%s,10,10,ARRAY[]::bytea[],1000,true,1000)', (H0,))
        self.c.execute("""INSERT INTO covenant_utxos
            (txid,vout,address,amount_sompi,script_pubkey,created_block,status)
            VALUES(%s,0,'audit-fixture',5,'\\x01',%s,'active')""", (H1, H0))
        self.c.execute((ROOT / 'crates/tn12-indexer-db/shadow-migrations/001_coordination.sql').read_text())
        self.instance = uuid.uuid4()
        self.c.execute("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10',%s)", (self.instance,))
        self.c.execute("""UPDATE shadow_v2.control SET checkpoint_hash=%s,
            checkpoint_score=10, ready=true, source_validated=true, seed_manifest='{}'""", (H0,))
        self.c.execute('SELECT shadow_v2.install_guards()')

    def drop_database(self):
        self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.name)))

    def scalar(self, query, args=()):
        return self.c.execute(query, args).fetchone()[0]

    def acquire(self, owner='A'):
        return self.scalar('SELECT shadow_v2.acquire(%s)', (owner,))

    def begin(self, epoch, count=1):
        steps = [{'kind': 'anchor', 'evidence': {'hash': H1.hex()}} for _ in range(count)]
        return self.scalar("""SELECT shadow_v2.begin_plan(%s,%s,%s,20,
            ARRAY['ingestor','projection'],%s)""", (epoch, H0, H1, Jsonb(steps)))

    def snapshot(self):
        # Includes accounting, readiness, checkpoints, public rows and every undo/cursor.
        tables = ('blocks', 'covenant_utxos', 'shadow_v2.control', 'shadow_v2.plans',
                  'shadow_v2.steps', 'shadow_v2.undo', 'shadow_v2.journal')
        return {table: self.scalar(sql.SQL("""SELECT COALESCE(
            jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)::text),'[]'::jsonb) FROM {} t""")
            .format(sql.Identifier(*table.split('.')))) for table in tables}

    def increase_budget(self, expected, approved, instance=None):
        # Same compare-and-set procedure as the operator runbook, under the fence lock.
        with self.c.transaction():
            self.c.execute('SELECT singleton FROM shadow_v2.control FOR UPDATE')
            return self.c.execute("""UPDATE shadow_v2.control c
                SET max_retained_bytes=%s FROM shadow_v2.identity i
                WHERE i.singleton=c.singleton AND i.instance_id=%s
                  AND c.max_retained_bytes=%s AND %s > c.max_retained_bytes
                RETURNING c.max_retained_bytes""",
                (approved, instance or self.instance, expected, approved)).fetchall()

    def test_full_schema_backup_restore_preserves_active_evidence(self):
        decoder="audit'quoted$restore_check$decoder"
        self.c.execute("UPDATE shadow_v2.control SET seed_manifest=%s",(Jsonb({
            'decoder_revision':decoder,'source_identity':{'decoder_revision':decoder}}),))
        restored='markets_restore_'+uuid.uuid4().hex
        self.admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(restored)))
        try:
            with tempfile.TemporaryDirectory(prefix='markets-full-restore-') as directory:
                backup=Path(directory)/'backup'
                with patch.dict(os.environ,{
                    'AUDIT_BACKUP_SOURCE':make_conninfo(DSN,dbname=self.name),
                    'AUDIT_BACKUP_TARGET':make_conninfo(DSN,dbname=restored)}):
                    snapshot_tools.backup(argparse.Namespace(source_env='AUDIT_BACKUP_SOURCE',
                        output=str(backup),decoder_revision=decoder))
                    snapshot_tools.restore(argparse.Namespace(target_env='AUDIT_BACKUP_TARGET',
                        input=str(backup),decoder_revision=decoder))
                with psycopg.connect(DSN,dbname=restored) as c:
                    self.assertEqual(c.execute('SELECT to_jsonb(u) FROM covenant_utxos u').fetchall(),
                                     self.c.execute('SELECT to_jsonb(u) FROM covenant_utxos u').fetchall())
                    self.assertEqual(c.execute('SELECT ready,checkpoint_hash FROM shadow_v2.control').fetchone(),(True,H0))
                    with self.assertRaises(psycopg.errors.ObjectNotInPrerequisiteState):
                        c.execute("DELETE FROM covenant_utxos")
        finally:
            self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(restored)))

    def test_cascade_inventory_requires_explicit_review(self):
        expected = json.loads((Path(__file__).parent / 'fixtures/public-cascades.json').read_text())
        actual = sorted([list(row) for row in self.c.execute(CASCADE_QUERY)])
        self.assertEqual(actual, expected,
                         'Changed FK effects require cascade/retention review, not blind fixture regeneration')
        unguarded = self.c.execute("""SELECT t.tablename FROM pg_tables t
            WHERE t.schemaname='public' AND t.tablename<>'_sqlx_migrations'
            AND (SELECT count(*) FROM pg_trigger tr JOIN pg_class cl ON cl.oid=tr.tgrelid
                 JOIN pg_namespace n ON n.oid=cl.relnamespace
                 WHERE n.nspname='public' AND cl.relname=t.tablename AND tr.tgenabled='O'
                 AND tr.tgname IN ('shadow_v2_guard','shadow_v2_write','shadow_v2_truncate'))<>3""").fetchall()
        self.assertEqual(unguarded, [])

    def test_unfenced_block_delete_preserves_active_output(self):
        before = self.snapshot()
        with self.assertRaises(psycopg.errors.ObjectNotInPrerequisiteState):
            self.c.execute('DELETE FROM blocks WHERE hash=%s', (H0,))
        self.assertEqual(self.snapshot(), before)

    def test_fenced_cascade_retains_active_output_preimage(self):
        epoch = self.acquire()
        plan = self.begin(epoch)
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)', (epoch, plan))
            self.c.execute('DELETE FROM blocks WHERE hash=%s', (H0,))
            self.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)', (epoch, plan))
        self.assertEqual(self.scalar('SELECT count(*) FROM covenant_utxos'), 0)
        preimages = self.c.execute("""SELECT table_name,before_row,after_row FROM shadow_v2.undo
            WHERE plan_id=%s AND operation='DELETE' AND table_name IN ('blocks','covenant_utxos')""", (plan,)).fetchall()
        self.assertEqual({row[0] for row in preimages}, {'blocks', 'covenant_utxos'})
        self.assertEqual(len(preimages), 2)
        output = next(row for row in preimages if row[0] == 'covenant_utxos')
        self.assertEqual(output[1]['status'], 'active')
        self.assertEqual(output[1]['amount_sompi'], 5)
        self.assertEqual(output[1]['script_pubkey'], '\\x01')
        self.assertIsNone(output[2])
        self.assertFalse(self.scalar('SELECT ready FROM shadow_v2.readiness()'))

    def test_budget_failure_rolls_back_cascade_and_progress(self):
        epoch = self.acquire()
        plan = self.begin(epoch)
        self.c.execute('UPDATE shadow_v2.control SET max_retained_bytes=retained_bytes+1')
        before = self.snapshot()
        with self.assertRaises(psycopg.errors.CheckViolation):
            with self.c.transaction():
                self.c.execute('SELECT shadow_v2.fence(%s,%s)', (epoch, plan))
                self.c.execute('DELETE FROM blocks WHERE hash=%s', (H0,))
                self.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)', (epoch, plan))
        self.assertEqual(self.snapshot(), before)

    def test_disable_legacy_cap_preserves_state_and_nonnegative_accounting(self):
        epoch=self.acquire()
        plan=self.begin(epoch)
        before=self.snapshot()
        maximum=self.scalar('SELECT max_retained_bytes FROM shadow_v2.control')
        disabled=(1<<63)-1
        self.assertEqual(self.increase_budget(maximum,disabled),[(disabled,)])
        before['shadow_v2.control'][0]['max_retained_bytes']=disabled
        self.assertEqual(self.snapshot(),before)
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.c.execute('UPDATE shadow_v2.control SET retained_bytes=-1')
        self.assertEqual(self.snapshot(),before)
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
            self.c.execute('UPDATE covenant_utxos SET amount_sompi=7 WHERE txid=%s',(H1,))
            self.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)',(epoch,plan))
        self.assertEqual(self.scalar('SELECT cursor FROM shadow_v2.plans WHERE id=%s',(plan,)),1)

    def test_budget_failure_before_plan_preserves_published_state(self):
        epoch = self.acquire()
        self.c.execute('UPDATE shadow_v2.control SET max_retained_bytes=1')
        before = self.snapshot()
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.begin(epoch)
        self.assertEqual(self.snapshot(), before)
        self.assertTrue(self.scalar('SELECT ready FROM shadow_v2.readiness()'))
        self.assertEqual(self.increase_budget(1, 1000000), [(1000000,)])
        plan = self.begin(epoch)
        self.assertEqual(self.scalar('SELECT active_plan FROM shadow_v2.control'), plan)
        self.assertFalse(self.scalar('SELECT ready FROM shadow_v2.readiness()'))

    def test_budget_recovery_resumes_committed_cursor_after_takeover(self):
        epoch = self.acquire()
        plan = self.begin(epoch, count=2)
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)', (epoch, plan))
            self.c.execute('UPDATE covenant_utxos SET amount_sompi=6 WHERE txid=%s', (H1,))
            self.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)', (epoch, plan))
        self.c.execute('UPDATE shadow_v2.control SET max_retained_bytes=retained_bytes+1')
        before = self.snapshot()
        with self.assertRaises(psycopg.errors.CheckViolation):
            with self.c.transaction():
                self.c.execute('SELECT shadow_v2.fence(%s,%s)', (epoch, plan))
                self.c.execute('UPDATE covenant_utxos SET amount_sompi=7 WHERE txid=%s', (H1,))
                self.c.execute('SELECT shadow_v2.finish_step(%s,%s,1)', (epoch, plan))
        self.assertEqual(self.snapshot(), before)
        maximum = self.scalar('SELECT max_retained_bytes FROM shadow_v2.control')
        self.assertEqual(self.increase_budget(maximum, maximum+1000000, uuid.uuid4()), [])
        self.assertEqual(self.increase_budget(maximum-1, maximum+1000000), [])
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.increase_budget(maximum, maximum+1000000), [(maximum+1000000,)])
        self.assertEqual(self.scalar('SELECT cursor FROM shadow_v2.plans WHERE id=%s', (plan,)), 1)
        self.c.execute("UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp()-interval '1 hour'")
        epoch2 = self.acquire('B')
        self.assertGreater(epoch2, epoch)
        self.assertEqual(self.scalar('SELECT active_plan FROM shadow_v2.control'), plan)
        with self.assertRaises(psycopg.errors.ObjectNotInPrerequisiteState):
            self.c.execute('SELECT shadow_v2.fence(%s,%s)', (epoch, plan))
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)', (epoch2, plan))
            self.c.execute('UPDATE covenant_utxos SET amount_sompi=7 WHERE txid=%s', (H1,))
            self.c.execute('SELECT shadow_v2.finish_step(%s,%s,1)', (epoch2, plan))
        for consumer in ('ingestor', 'projection'):
            self.c.execute('SELECT shadow_v2.consumer_done(%s,%s,%s)', (epoch2, plan, consumer))
        revision = self.scalar('SELECT revision FROM shadow_v2.control')
        self.c.execute('SELECT shadow_v2.publish(%s,%s,%s)', (epoch2, plan, revision))
        self.assertFalse(self.scalar('SELECT ready FROM shadow_v2.readiness()'))
        self.c.execute('SELECT shadow_v2.release(%s,%s)', (epoch2, plan))
        self.assertEqual(self.c.execute('SELECT active_plan,completed_plan,ready,checkpoint_hash FROM shadow_v2.control').fetchone(),
                         (None, plan, True, H1))
        self.assertEqual(self.scalar('SELECT amount_sompi FROM covenant_utxos WHERE txid=%s', (H1,)), 7)
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.undo WHERE table_name='covenant_utxos'"), 2)


if __name__ == '__main__':
    unittest.main(verbosity=2)
