"""Ownership remains checked on every call while redundant heartbeat writes coalesce."""
from pathlib import Path
import unittest
import psycopg
import test_coordination as baseline

UPGRADE = Path(__file__).resolve().parents[2] / 'crates/tn12-indexer-db/shadow-migrations/023_coalesced_fence_heartbeat.sql'

class FenceHeartbeat(baseline.Coordination):
    def setUp(self):
        super().setUp()
        self.c.execute(UPGRADE.read_text())

    def test_repeated_guards_do_not_rewrite_the_control_row_per_call(self):
        e=self.acquire(); p=self.begin(e)
        self.c.execute('CREATE TEMP TABLE heartbeat_writes(at timestamptz)')
        self.c.execute("CREATE FUNCTION pg_temp.count_heartbeat() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO heartbeat_writes VALUES(NEW.heartbeat_at); RETURN NEW; END $$")
        self.c.execute('CREATE TRIGGER count_heartbeat AFTER UPDATE OF heartbeat_at ON shadow_v2.control FOR EACH ROW EXECUTE FUNCTION pg_temp.count_heartbeat()')
        before=self.scalar('SELECT revision FROM shadow_v2.control')
        self.c.execute('DO $$ BEGIN FOR i IN 1..1000 LOOP PERFORM shadow_v2.fence(%s,%s); END LOOP; END $$' % (e,p))
        self.assertLess(self.scalar('SELECT count(*) FROM heartbeat_writes'),500)
        self.assertEqual(self.scalar('SELECT revision FROM shadow_v2.control'),before)
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.undo'),0)

    def test_expired_and_future_heartbeat_refresh_and_rollback(self):
        e=self.acquire(); p=self.begin(e)
        for offset in ('-1 second','1 hour'):
            self.c.execute('UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp()+%s::interval',(offset,))
            previous=self.scalar('SELECT heartbeat_at FROM shadow_v2.control')
            with self.assertRaisesRegex(RuntimeError,'rollback'):
                with self.c.transaction():
                    self.c.execute('SELECT shadow_v2.fence(%s,%s)',(e,p))
                    self.assertTrue(self.scalar("SELECT heartbeat_at BETWEEN clock_timestamp()-interval '1 second' AND clock_timestamp() FROM shadow_v2.control"))
                    raise RuntimeError('rollback')
            self.assertEqual(self.scalar('SELECT heartbeat_at FROM shadow_v2.control'),previous)
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(e,p))
            self.assertNotEqual(self.scalar('SELECT heartbeat_at FROM shadow_v2.control'),previous)

    def test_recent_heartbeat_still_locks_and_validates_every_call(self):
        e=self.acquire(); p=self.begin(e)
        with self.c.transaction(), self.connect() as other:
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(e,p))
            other.execute("SET lock_timeout='50ms'")
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                other.execute("SELECT shadow_v2.acquire('other',1)")
        self.expect('stale owner or plan','SELECT shadow_v2.fence(%s,%s)',(e+1,p))
        self.expect('stale owner or plan','SELECT shadow_v2.fence(%s,%s)',(e,p+1))
        self.expect('stale owner or plan','SELECT shadow_v2.fence(NULL,%s)',(p,))
        self.c.execute("UPDATE shadow_v2.plans SET status='sealed' WHERE id=%s",(p,))
        self.expect('plan sealed','SELECT shadow_v2.fence(%s,%s)',(e,p))

    def test_heartbeat_refreshes_during_a_long_transaction(self):
        e=self.acquire();p=self.begin(e)
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(e,p))
            first=self.scalar('SELECT heartbeat_at FROM shadow_v2.control')
            self.c.execute('SELECT pg_sleep(0.15)')
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(e,p))
            self.assertGreater(self.scalar('SELECT heartbeat_at FROM shadow_v2.control'),first)
        self.expect('ownership held',"SELECT shadow_v2.acquire('other',1)")
        self.c.execute(UPGRADE.read_text())
        self.c.execute('SELECT shadow_v2.fence(%s,%s)',(e,p))

if __name__ == '__main__':
    unittest.main()
