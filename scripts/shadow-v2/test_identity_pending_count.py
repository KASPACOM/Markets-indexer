import os
from pathlib import Path
import unittest
import uuid
import psycopg
from psycopg import sql

ROOT=Path(__file__).resolve().parents[2]

@unittest.skipUnless(os.environ.get('SHADOW_TEST_ADMIN_DSN'),'requires disposable PostgreSQL')
class IdentityCount(unittest.TestCase):
    def setUp(self):
        self.admin=psycopg.connect(os.environ['SHADOW_TEST_ADMIN_DSN'],autocommit=True)
        self.name='identity_count_'+uuid.uuid4().hex
        self.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(self.name)))
        self.c=psycopg.connect(os.environ['SHADOW_TEST_ADMIN_DSN'],dbname=self.name,autocommit=True)
        self.c.execute("CREATE SCHEMA shadow_v2; CREATE TABLE shadow_v2.control(singleton boolean); CREATE TABLE indexer_deferred_decodes(id int PRIMARY KEY,status text NOT NULL,reason text NOT NULL)")
        self.c.execute("INSERT INTO indexer_deferred_decodes VALUES(1,'pending','identity_dependency:a'),(2,'pending','other'),(3,'resolved','identity_dependency:b')")
        with self.c.transaction(): self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/025_identity_pending_count.sql').read_text())
    def tearDown(self):
        self.c.close(); self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.name))); self.admin.close()
    def verify(self,expected):
        actual=self.c.execute("SELECT (SELECT pending FROM shadow_v2.identity_pending_count),count(*) FROM indexer_deferred_decodes WHERE status='pending' AND reason LIKE 'identity_dependency:%'").fetchone()
        self.assertEqual(actual,(expected,expected))
    def test_exact_subset_not_all_pending_with_replay_and_rollback(self):
        self.verify(1)
        with self.c.transaction():
            self.c.execute('SET LOCAL session_replication_role=replica')
            self.c.execute("UPDATE indexer_deferred_decodes SET reason='identity_dependency:new' WHERE id=2")
        self.verify(2)
        with self.assertRaises(RuntimeError):
            with self.c.transaction():
                self.c.execute("DELETE FROM indexer_deferred_decodes WHERE id=1")
                self.verify(1);raise RuntimeError('crash before commit')
        self.verify(2)
        self.c.execute("UPDATE indexer_deferred_decodes SET status='resolved' WHERE id=1");self.verify(1)
        self.c.execute('DELETE FROM indexer_deferred_decodes WHERE id=2');self.verify(0)
    def test_reinstall_recounts_existing_rows(self):
        self.c.execute('UPDATE shadow_v2.identity_pending_count SET pending=99')
        with self.c.transaction(): self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/025_identity_pending_count.sql').read_text())
        self.verify(1)

if __name__=='__main__': unittest.main()
