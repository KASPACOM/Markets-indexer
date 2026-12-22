"""Real PostgreSQL restore/resume proof for the deployed format-2 database."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch
import uuid
import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.types.json import Jsonb
import split_snapshot as snapshot

ROOT = Path(__file__).resolve().parents[2]
DSN = os.environ.get('SHADOW_TEST_ADMIN_DSN')


@unittest.skipUnless(DSN, 'requires isolated PostgreSQL admin DSN')
class SplitSnapshot(unittest.TestCase):
    def setUp(self):
        self.admin = psycopg.connect(DSN, autocommit=True)
        self.names = []
        self.temp = tempfile.TemporaryDirectory(prefix='split-base-')
        self.addCleanup(self.cleanup)
        self.source = self.database(); self.target = self.database()
        os.environ['SPLIT_BASE_SOURCE'] = make_conninfo(DSN, dbname=self.source)
        os.environ['SPLIT_BASE_TARGET'] = make_conninfo(DSN, dbname=self.target)
        self.c = psycopg.connect(os.environ['SPLIT_BASE_SOURCE'], autocommit=True)
        self.instance = str(uuid.uuid4())
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/001_coordination.sql').read_text())
        self.c.execute("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10',%s)", (self.instance,))
        self.c.execute("CREATE TABLE covenant_utxos(txid bytea, vout int, status text, amount bigint, PRIMARY KEY(txid,vout)); INSERT INTO covenant_utxos VALUES(decode(repeat('01',32),'hex'),0,'active',100)")
        self.c.execute("UPDATE shadow_v2.control SET checkpoint_hash=%s,checkpoint_score=10,source_validated=true,seed_manifest=%s", (bytes(32),Jsonb({'decoder_revision':'fixture','source_identity':{'decoder_revision':'fixture'}})))
        with self.c.transaction():
            self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/003_worker_split.sql').read_text())
        self.c.execute('SELECT shadow_v2.install_guards()')
        self.base = Path(self.temp.name)/'base'; self.receipt = Path(self.temp.name)/'receipt.json'

    def database(self):
        name = 'split_base_'+uuid.uuid4().hex; self.names.append(name)
        self.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name))); return name

    def cleanup(self):
        if hasattr(self, 'c'): self.c.close()
        for name in self.names: self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))
        self.admin.close(); self.temp.cleanup()

    def export(self):
        return snapshot.backup(argparse.Namespace(source_env='SPLIT_BASE_SOURCE', output=str(self.base), decoder_revision='fixture'))

    def restore(self):
        return snapshot.restore(argparse.Namespace(target_env='SPLIT_BASE_TARGET', input=str(self.base), decoder_revision='fixture', instance_id=self.instance, receipt=str(self.receipt)))

    def test_idle_format_two_restores_fenced_without_source_history(self):
        self.export(); self.restore()
        with psycopg.connect(os.environ['SPLIT_BASE_TARGET']) as c:
            self.assertEqual(c.execute('SELECT format_version FROM shadow_v2.identity').fetchone(), (2,))
            self.assertEqual(c.execute('SELECT ready,source_validated FROM shadow_v2.control').fetchone(), (False,False))
            self.assertEqual(c.execute('SELECT ready FROM shadow_v2.serving').fetchone(), (False,))
            self.assertEqual(c.execute('SELECT amount FROM covenant_utxos').fetchone(), (100,))
        self.assertFalse(json.loads(self.receipt.read_text())['source_history_used'])

    def test_partial_plan_restores_exact_cursor_and_resumes_after_takeover(self):
        epoch = self.c.execute("SELECT shadow_v2.acquire('old')").fetchone()[0]
        plan = self.c.execute("SELECT shadow_v2.begin_canonical(%s,%s,%s,20,%s)",
                              (epoch,bytes(32),bytes([2])*32,Jsonb([{'kind':'anchor','evidence':{}},{'kind':'anchor','evidence':{}}]))).fetchone()[0]
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)', (epoch,plan))
            self.c.execute('UPDATE covenant_utxos SET amount=150')
            self.c.execute('UPDATE shadow_v2.plans SET cursor=1 WHERE id=%s', (plan,))
        m = self.export(); self.restore()
        with psycopg.connect(os.environ['SPLIT_BASE_TARGET'], autocommit=True) as c:
            self.assertEqual(c.execute('SELECT active_plan,revision FROM shadow_v2.control').fetchone(), (plan,m['state']['control']['revision']))
            self.assertEqual(c.execute('SELECT cursor FROM shadow_v2.plans WHERE id=%s',(plan,)).fetchone(), (1,))
            self.assertEqual(c.execute('SELECT amount FROM covenant_utxos').fetchone(), (150,))
            c.execute("UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp()-interval '1 minute',source_validated=true")
            new_epoch = c.execute("SELECT shadow_v2.acquire('new')").fetchone()[0]
            self.assertGreater(new_epoch,epoch)
            with c.transaction():
                c.execute('SELECT shadow_v2.fence(%s,%s)',(new_epoch,plan))
                c.execute('UPDATE covenant_utxos SET amount=200')
                c.execute('UPDATE shadow_v2.plans SET cursor=2 WHERE id=%s',(plan,))
                c.execute("SELECT shadow_v2.consumer_done(%s,%s,'ingestor')",(new_epoch,plan))
                rev=c.execute('SELECT revision FROM shadow_v2.control').fetchone()[0]
                c.execute('SELECT shadow_v2.complete_canonical(%s,%s,%s)',(new_epoch,plan,rev))
            self.assertEqual(c.execute('SELECT active_plan,checkpoint_score FROM shadow_v2.control').fetchone(),(None,20))
            self.assertEqual(c.execute('SELECT count(*) FROM shadow_v2.undo').fetchone(),(2,))

    def test_corrupt_manifest_state_rolls_back_restore_before_receipt(self):
        self.export()
        m=json.loads((self.base/'manifest.json').read_text());m['state']['control']['revision']+=1
        (self.base/'manifest.json').write_text(json.dumps(m))
        with self.assertRaises(subprocess.CalledProcessError): self.restore()
        with psycopg.connect(os.environ['SPLIT_BASE_TARGET']) as c:
            self.assertIsNone(c.execute("SELECT to_regclass('shadow_v2.control')").fetchone()[0])
        self.assertFalse(self.receipt.exists())

    def test_checksum_error_never_creates_receipt(self):
        self.export()
        with (self.base/'database.dump').open('ab') as out: out.write(b'corrupt')
        with self.assertRaisesRegex(ValueError,'checksum'): self.restore()
        self.assertFalse(self.receipt.exists())

    def test_long_dump_survives_database_idle_transaction_timeout(self):
        # Production closes idle transactions after one minute. Scale that down
        # and delay the child process while the exporting connection is idle.
        self.admin.execute(sql.SQL("ALTER DATABASE {} SET idle_in_transaction_session_timeout='50ms'").format(sql.Identifier(self.source)))
        original_run = subprocess.run

        def delayed_dump(command, **kwargs):
            if Path(command[0]).name == 'pg_dump':
                time.sleep(0.2)
            return original_run(command, **kwargs)

        with patch.object(snapshot.subprocess, 'run', side_effect=delayed_dump):
            self.export()
        self.restore()
        with psycopg.connect(os.environ['SPLIT_BASE_SOURCE']) as fresh:
            self.assertEqual(fresh.execute('SHOW idle_in_transaction_session_timeout').fetchone(), ('50ms',))


if __name__ == '__main__': unittest.main()
