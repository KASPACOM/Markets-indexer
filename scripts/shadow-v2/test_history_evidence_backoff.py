"""Missing retained evidence backs off without becoming complete or terminal."""
import unittest
import test_independent_history as original

UPGRADE=original.ROOT/'crates/tn12-indexer-db/shadow-migrations/016_history_evidence_backoff.sql'
MESSAGE='retained evidence or preceding dependency unavailable; coverage remains incomplete'

class EvidenceBackoff(original.History):
    def setUp(self):
        super().setUp()
        self.c.execute(UPGRADE.read_text())

    def record_failure(self,kind='source_unavailable',message=MESSAGE):
        job,epoch=self.claim()[0]
        self.assertTrue(self.scalar("SELECT shadow_v2.history_failed(%s,%s,'worker',%s,%s)",(job,epoch,kind,message)))
        return dict(zip(('state','error_kind','consecutive_failures','delay'), self.c.execute("SELECT state,error_kind,consecutive_failures,extract(epoch FROM next_attempt_at-clock_timestamp()) AS delay FROM shadow_v2.history_jobs WHERE id=%s",(job,)).fetchone()))

    def test_existing_repeated_absence_gets_hourly_retry(self):
        self.enqueue()
        self.c.execute("UPDATE shadow_v2.history_jobs SET state='retry',attempts=500,consecutive_failures=500,error_kind='source_unavailable',last_error=%s",(MESSAGE,))
        row=self.record_failure()
        self.assertEqual(row['state'],'retry');self.assertEqual(row['error_kind'],'evidence_pending')
        self.assertEqual(row['consecutive_failures'],501)
        self.assertGreater(row['delay'],3590);self.assertLessEqual(row['delay'],3600)
        self.assertEqual(self.scalar('SELECT status FROM indexer_deferred_decodes'),'pending')

    def test_unchanged_absence_escalates_and_manual_retry_is_immediate(self):
        self.enqueue()
        for n in range(1,13):
            row=self.record_failure()
            self.assertEqual(row['consecutive_failures'],n)
            if n==3:self.assertGreater(row['delay'],890);self.assertLessEqual(row['delay'],900)
            self.c.execute("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()")
        job=self.scalar('SELECT id FROM shadow_v2.history_jobs')
        self.assertTrue(self.scalar('SELECT shadow_v2.history_retry(%s)',(job,)))
        self.assertEqual(self.scalar('SELECT consecutive_failures FROM shadow_v2.history_jobs'),0)
        row=self.record_failure();self.assertEqual(row['consecutive_failures'],1);self.assertLessEqual(row['delay'],300)

    def test_network_failure_keeps_short_retry_and_resets_evidence_streak(self):
        self.enqueue()
        self.c.execute("UPDATE shadow_v2.history_jobs SET attempts=500,consecutive_failures=500,error_kind='evidence_pending',last_error=%s",(MESSAGE,))
        row=self.record_failure(message='source_unavailable: connection refused')
        self.assertEqual(row['error_kind'],'source_unavailable');self.assertEqual(row['consecutive_failures'],1)
        self.assertLessEqual(row['delay'],300)

if __name__=='__main__':unittest.main()
