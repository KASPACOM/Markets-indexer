"""Canonical coordination keeps semantics while avoiding heap scans."""
from pathlib import Path
import unittest
import test_worker_split as baseline

ROOT = Path(__file__).resolve().parents[2]
UPGRADE = ROOT / 'crates/tn12-indexer-db/shadow-migrations/026_keyed_canonical_control.sql'
SIGNATURES = ('acquire(text,integer)', 'consumer_done(bigint,bigint,text)',
              'begin_canonical(bigint,bytea,bytea,bigint,jsonb,bigint)',
              'complete_canonical(bigint,bigint,bigint)')

class KeyedCanonical(baseline.WorkerSplit):
    def setUp(self):
        super().setUp()
        self.before = {s: self.scalar('SELECT prosrc FROM pg_proc WHERE oid=%s::regprocedure', ('shadow_v2.'+s,)) for s in SIGNATURES}
        if UPGRADE.exists():
            self.c.execute(UPGRADE.read_text())

    def test_hot_functions_use_singleton_key(self):
        for signature in SIGNATURES:
            body = self.scalar('SELECT prosrc FROM pg_proc WHERE oid=%s::regprocedure', ('shadow_v2.'+signature,))
            self.assertNotIn('FROM shadow_v2.control;', body)
            self.assertNotIn('FROM shadow_v2.control FOR UPDATE', body)
            self.assertIn('WHERE singleton', body)

    def test_only_key_predicates_change(self):
        for signature, original in self.before.items():
            expected = original.replace('FROM shadow_v2.control FOR UPDATE', 'FROM shadow_v2.control WHERE singleton FOR UPDATE')
            expected = expected.replace('FROM shadow_v2.control;', 'FROM shadow_v2.control WHERE singleton;')
            expected = expected.replace('heartbeat_at = clock_timestamp() RETURNING', 'heartbeat_at = clock_timestamp() WHERE singleton RETURNING')
            expected = expected.replace('retained_bytes=retained_bytes+v_bytes;', 'retained_bytes=retained_bytes+v_bytes WHERE singleton;')
            expected = expected.replace('checkpoint_score=p.target_score;', 'checkpoint_score=p.target_score WHERE singleton;')
            expected = expected.replace('CROSS JOIN shadow_v2.control control\n', 'CROSS JOIN shadow_v2.control control WHERE control.singleton\n')
            actual = self.scalar('SELECT prosrc FROM pg_proc WHERE oid=%s::regprocedure', ('shadow_v2.'+signature,))
            self.assertEqual(' '.join(actual.split()), ' '.join(expected.split()))
        self.c.execute(UPGRADE.read_text())

if __name__ == '__main__':
    unittest.main()
