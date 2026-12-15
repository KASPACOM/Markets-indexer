"""Run the entire coordination suite against the indexed-fence upgrade."""
from pathlib import Path
import unittest
import psycopg
import test_coordination as baseline

UPGRADE = Path(__file__).resolve().parents[2] / 'crates/tn12-indexer-db/shadow-migrations/013_indexed_fence.sql'

class IndexedFence(baseline.Coordination):
    def setUp(self):
        super().setUp()
        self.c.execute(UPGRADE.read_text())

    def test_only_access_predicates_change(self):
        original = baseline.MIGRATION.read_text()
        body = original.split('CREATE FUNCTION shadow_v2.fence(', 1)[1].split('AS $$', 1)[1].split('END $$;', 1)[0] + 'END '
        expected = body.replace('FROM shadow_v2.control FOR UPDATE;',
                                'FROM shadow_v2.control WHERE singleton FOR UPDATE;')
        expected = expected.replace('SET heartbeat_at = clock_timestamp();',
                                    'SET heartbeat_at = clock_timestamp() WHERE singleton;')
        actual = self.scalar("SELECT prosrc FROM pg_proc WHERE oid='shadow_v2.fence(bigint,bigint)'::regprocedure")
        self.assertEqual(' '.join(actual.split()), ' '.join(expected.split()))
        self.c.execute(UPGRADE.read_text())  # Repeat application is safe.

    def test_singleton_index_plan_after_heap_growth(self):
        self.c.execute('ALTER TABLE shadow_v2.control SET (autovacuum_enabled=false)')
        with self.c.transaction():
            for _ in range(1500):
                self.c.execute('UPDATE shadow_v2.control SET revision=revision+1 WHERE singleton')
        self.c.execute('VACUUM (TRUNCATE FALSE, ANALYZE) shadow_v2.control')
        plan = self.scalar('EXPLAIN (FORMAT JSON) SELECT * FROM shadow_v2.control WHERE singleton')[0]['Plan']
        self.assertEqual(plan['Node Type'], 'Index Scan')
        self.assertEqual(plan['Index Name'], 'control_pkey')
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.c.execute('INSERT INTO shadow_v2.control(singleton) VALUES(false)')
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.control'), 1)

if __name__ == '__main__':
    unittest.main()
