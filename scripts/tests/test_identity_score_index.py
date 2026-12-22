"""Verify coverage semantics and indexed admission on disposable PostgreSQL."""
import json
import os
from pathlib import Path
import unittest
import uuid
import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parents[2]
QUERY = "SELECT max(blue_score) FROM indexer_deferred_decodes WHERE status='pending' AND reason LIKE 'identity_dependency:%'"

class IdentityIndex(unittest.TestCase):
    def test_partial_index_preserves_results_and_avoids_full_scan(self):
        dsn = os.environ['SHADOW_TEST_ADMIN_DSN']
        schema = 'identity_index_' + uuid.uuid4().hex
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
            try:
                conn.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
                conn.execute('CREATE TABLE indexer_deferred_decodes (blue_score bigint, status text, reason text)')
                conn.execute("INSERT INTO indexer_deferred_decodes SELECT i,'pending','identity_dependency:parent' FROM generate_series(1,10000) i")
                conn.execute("INSERT INTO indexer_deferred_decodes VALUES(999999,'complete','identity_dependency:parent'),(888888,'pending','other'),(777777,'pending',NULL),(NULL,'pending','identity_dependency:unknown')")
                self.assertEqual(conn.execute(QUERY).fetchone()[0],10000)
                migration=(ROOT/'crates/tn12-indexer-db/migrations/20261222000000_deferred_identity_score.sql').read_text()
                conn.execute(migration)
                conn.execute('ANALYZE indexer_deferred_decodes')
                plan=conn.execute('EXPLAIN (FORMAT JSON) '+QUERY).fetchone()[0]
                self.assertIn('indexer_deferred_identity_score',json.dumps(plan))
                self.assertNotIn('Seq Scan',json.dumps(plan))
                conn.execute("UPDATE indexer_deferred_decodes SET status='complete' WHERE blue_score=10000")
                self.assertEqual(conn.execute(QUERY).fetchone()[0],9999)
                conn.execute("UPDATE indexer_deferred_decodes SET status='pending' WHERE blue_score=10000")
                self.assertEqual(conn.execute(QUERY).fetchone()[0],10000)
                conn.execute("DELETE FROM indexer_deferred_decodes WHERE reason LIKE 'identity_dependency:%'")
                self.assertIsNone(conn.execute(QUERY).fetchone()[0])
            finally:
                conn.execute('SET search_path TO public')
                conn.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))

if __name__ == '__main__': unittest.main()
