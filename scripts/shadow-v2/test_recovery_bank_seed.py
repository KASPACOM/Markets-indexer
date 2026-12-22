import os
import argparse
import tempfile
from pathlib import Path
from psycopg.conninfo import make_conninfo
import split_snapshot
import unittest
from unittest.mock import patch
import psycopg
from psycopg import sql
import serving
import test_serving_retry


class RecoverySeed(unittest.TestCase):
    def test_existing_completed_history_reseeds_empty_banks_then_publishes_next_completion(self):
        fixture=test_serving_retry.ServingRetry('runTest');fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.c.execute("CREATE TABLE indexer_deferred_decodes(id int PRIMARY KEY,status text NOT NULL,reason text NOT NULL)")
        fixture.c.execute("INSERT INTO indexer_deferred_decodes VALUES(1,'pending','identity_dependency:a'),(2,'pending','other')")
        with fixture.source.transaction(): serving.install_identity_count(fixture.source)
        fixture.complete('before recovery')
        # Restore the actual full source into an isolated copy before reseeding.
        fixture.c.execute("UPDATE shadow_v2.control SET seed_manifest=jsonb_build_object('decoder_revision','fixture','source_identity',jsonb_build_object('decoder_revision','fixture'))")
        fixture.c.execute('ALTER TABLE covenant_utxos ADD COLUMN vout int DEFAULT 0')
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        base=Path(temp.name)/'base'
        manifest=split_snapshot.backup(argparse.Namespace(source_env=fixture.keys[0],output=str(base),decoder_revision='fixture'))
        copy_name='recovery_seed_'+fixture.fixture.name
        fixture.fixture.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(copy_name)))
        self.addCleanup(lambda:fixture.fixture.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(copy_name))))
        os.environ['RECOVERY_SEED_TARGET']=make_conninfo(fixture.fixture.dsn,dbname=copy_name)
        split_snapshot.restore(argparse.Namespace(target_env='RECOVERY_SEED_TARGET',input=str(base),decoder_revision='fixture',
            instance_id=manifest['state']['identity']['instance_id'],receipt=str(Path(temp.name)/'receipt.json')))
        fixture.source.close()
        fixture.c=psycopg.connect(os.environ['RECOVERY_SEED_TARGET'],autocommit=True);self.addCleanup(fixture.c.close)
        original=fixture.fixture.c
        fixture.fixture.c=fixture.c
        self.addCleanup(lambda:setattr(fixture.fixture,'c',original))
        os.environ[fixture.keys[0]]=os.environ['RECOVERY_SEED_TARGET']
        fixture.source=serving.connect(fixture.keys[0]);self.addCleanup(fixture.source.close)
        fixture.c.execute('UPDATE shadow_v2.control SET source_validated=true')
        with self.assertRaisesRegex(ValueError,'recovery seed must be explicit'):
            serving.seed(fixture.keys[0],fixture.keys[1:])
        for name in fixture.names:
            fixture.fixture.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))
            fixture.fixture.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
        serving.seed(fixture.keys[0],fixture.keys[1:],recovery=True)
        for env in fixture.keys[1:]:
            with psycopg.connect(os.environ[env]) as c:
                self.assertEqual(c.execute('SELECT sequence,verified FROM serving_v2.bank').fetchone(),(1,True))
                self.assertEqual(c.execute('SELECT ready FROM shadow_v2.control').fetchone(),(False,))
                self.assertEqual(c.execute('SELECT value FROM fixture').fetchone(),('before recovery',))
                self.assertEqual(c.execute('SELECT pending FROM shadow_v2.identity_pending_count').fetchone(),(1,))
        fixture.complete('after recovery')
        with patch.object(serving.subprocess,'run'):
            self.assertTrue(fixture.build())
        fixture.assert_bank_value('after recovery')
        self.assertEqual(fixture.published()['sequence'],2)


if __name__=='__main__': unittest.main()
