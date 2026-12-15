"""Coordination invariants and keyed updates for hot undo/cursor accounting."""
from pathlib import Path
import unittest
import test_coordination as baseline
import test_indexed_fence as indexed

UPGRADE = Path(__file__).resolve().parents[2] / 'crates/tn12-indexer-db/shadow-migrations/014_indexed_control_writes.sql'

class IndexedControlWrites(indexed.IndexedFence):
    def setUp(self):
        super().setUp()
        self.c.execute(UPGRADE.read_text())

    def test_only_control_update_predicates_change(self):
        original = baseline.MIGRATION.read_text()
        cases = [
            ('guard_write', 'shadow_v2.guard_write()',
             'SET revision=revision+1,retained_bytes=retained_bytes+v_bytes;',
             'SET revision=revision+1,retained_bytes=retained_bytes+v_bytes WHERE singleton;'),
            ('finish_step', 'shadow_v2.finish_step(bigint,bigint,bigint)',
             'SET revision = revision + 1 RETURNING revision INTO v_revision;',
             'SET revision = revision + 1 WHERE singleton RETURNING revision INTO v_revision;'),
        ]
        for name, signature, old, new in cases:
            body = original.split('CREATE FUNCTION shadow_v2.' + name + '(', 1)[1].split('AS $$', 1)[1].split('END $$;', 1)[0] + 'END '
            self.assertEqual(body.count(old), 1)
            actual = self.scalar('SELECT prosrc FROM pg_proc WHERE oid=%s::regprocedure', (signature,))
            self.assertEqual(' '.join(actual.split()), ' '.join(body.replace(old, new).split()))
        self.c.execute(UPGRADE.read_text())

    def test_singleton_index_plan_after_heap_growth(self):
        super().test_singleton_index_plan_after_heap_growth()
        # EXPLAIN without ANALYZE does not execute either UPDATE.
        for statement in (
            'UPDATE shadow_v2.control SET revision=revision+1,retained_bytes=retained_bytes+1 WHERE singleton',
            'UPDATE shadow_v2.control SET revision=revision+1 WHERE singleton RETURNING revision',
        ):
            plan = self.scalar('EXPLAIN (FORMAT JSON) ' + statement)[0]['Plan']
            scan = plan['Plans'][0]
            self.assertEqual(scan['Node Type'], 'Index Scan')
            self.assertEqual(scan['Index Name'], 'control_pkey')

if __name__ == '__main__':
    unittest.main()
