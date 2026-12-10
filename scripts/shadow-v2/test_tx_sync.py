"""Bounded sync intake on disposable PostgreSQL; no canonical data mutations."""
import concurrent.futures
import threading
import os
from pathlib import Path
import unittest
import uuid
import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parents[2]

class SyncQueue(unittest.TestCase):
    def setUp(self):
        self.dsn = os.environ['SHADOW_TEST_ADMIN_DSN']
        self.admin = psycopg.connect(self.dsn, autocommit=True)
        self.name = 'tx_sync_test_' + uuid.uuid4().hex
        self.admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.name)))
        self.db = psycopg.connect(self.dsn, dbname=self.name, autocommit=True)
        self.db.execute('CREATE SCHEMA shadow_v2')
        self.db.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/003_tx_sync.sql').read_text())

    def tearDown(self):
        self.db.close()
        self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.name)))
        self.admin.close()

    def enqueue(self, n=1):
        return self.db.execute('SELECT shadow_v2.request_tx_sync(%s)', (n.to_bytes(32, 'big'),)).fetchone()[0]

    def test_deduplicates_without_extending_expiry(self):
        first = self.enqueue()
        self.assertEqual(self.enqueue(), first)
        self.assertEqual(self.db.execute('SELECT count(*) FROM shadow_v2.tx_sync_requests').fetchone()[0], 1)

    def test_expired_request_can_be_requested_again(self):
        first = self.enqueue()
        self.db.execute("UPDATE shadow_v2.tx_sync_requests SET expires_at=clock_timestamp()-interval '1 second'")
        self.assertGreater(self.enqueue(), first)

    def test_capacity_is_bounded_and_existing_request_still_works(self):
        self.db.execute("INSERT INTO shadow_v2.tx_sync_requests(txid) SELECT decode(lpad(to_hex(n),64,'0'),'hex') FROM generate_series(1,1024) n")
        self.assertIsNotNone(self.enqueue(1))
        with self.assertRaisesRegex(psycopg.Error, 'sync queue full'):
            self.enqueue(1025)
        self.assertEqual(self.db.execute('SELECT count(*) FROM shadow_v2.tx_sync_requests').fetchone()[0], 1024)

    def test_competing_requests_cannot_overfill_last_slot(self):
        self.db.execute("INSERT INTO shadow_v2.tx_sync_requests(txid) SELECT decode(lpad(to_hex(n),64,'0'),'hex') FROM generate_series(1,1023) n")
        barrier = threading.Barrier(2)
        def request(n):
            with psycopg.connect(self.dsn, dbname=self.name, autocommit=True) as db:
                barrier.wait(timeout=5)
                try:
                    db.execute('SELECT shadow_v2.request_tx_sync(%s)', (n.to_bytes(32, 'big'),))
                    return True
                except psycopg.Error as error:
                    self.assertEqual(error.sqlstate, '54000')
                    return False
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            self.assertEqual(sorted(executor.map(request, [1024, 1025])), [False, True])
        self.assertEqual(self.db.execute('SELECT count(*) FROM shadow_v2.tx_sync_requests').fetchone()[0], 1024)

    def test_rollback_does_not_leave_request_or_notification(self):
        listener = psycopg.connect(self.dsn, dbname=self.name, autocommit=True)
        try:
            listener.execute('LISTEN shadow_v2_tx_sync')
            with self.db.transaction():
                self.enqueue()
                raise psycopg.Rollback()
            self.assertEqual(self.db.execute('SELECT count(*) FROM shadow_v2.tx_sync_requests').fetchone()[0], 0)
            self.assertEqual(list(listener.notifies(timeout=0.1, stop_after=1)), [])
        finally:
            listener.close()

    def test_invalid_txid_is_rejected(self):
        for value in (None, b'', bytes(31), bytes(33)):
            with self.assertRaises(psycopg.Error):
                self.db.execute('SELECT shadow_v2.request_tx_sync(%s)', (value,))

    def test_request_survives_connection_restart(self):
        self.enqueue()
        self.db.close()
        self.db = psycopg.connect(self.dsn, dbname=self.name, autocommit=True)
        self.assertEqual(self.db.execute('SELECT count(*) FROM shadow_v2.tx_sync_requests').fetchone()[0], 1)

    def test_notification_and_row_commit_together(self):
        listener = psycopg.connect(self.dsn, dbname=self.name, autocommit=True)
        try:
            listener.execute('LISTEN shadow_v2_tx_sync')
            with self.db.transaction():
                self.enqueue()
                self.assertEqual(list(listener.notifies(timeout=0.1, stop_after=1)), [])
            messages = list(listener.notifies(timeout=2, stop_after=1))
            self.assertEqual(len(messages), 1)
            self.assertEqual(messages[0].channel, 'shadow_v2_tx_sync')
        finally:
            listener.close()

if __name__ == '__main__':
    unittest.main()
