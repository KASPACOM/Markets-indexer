"""Expired unavailable history stays unverified and does not occupy retries."""
import unittest
import test_history_evidence_backoff as backoff
from test_worker_split import H0,H1

class RetentionPolicy(backoff.EvidenceBackoff):
    def setUp(self):
        super().setUp()
        policy=backoff.original.ROOT/'crates/tn12-indexer-db/shadow-migrations/027_history_retention_policy.sql'
        if policy.exists():self.c.execute(policy.read_text())

    def age(self, days):
        self.c.execute("UPDATE blocks SET timestamp_ms=(extract(epoch FROM clock_timestamp()-%s*interval '1 day')*1000)::bigint",(days,))

    def test_old_absent_job_is_parked_without_certification(self):
        self.enqueue();self.age(8)
        self.c.execute('UPDATE shadow_v2.control SET checkpoint_score=2000')
        row=self.record_failure(kind='source_missing',message='source returned missing parent')
        self.assertEqual((row['state'],row['error_kind']),('needs_review','outside_retention'))
        self.assertEqual(self.scalar('SELECT status FROM indexer_deferred_decodes'),'pending')
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.history_receipts'),0)
        self.assertEqual(self.claim(),[])
        job=self.scalar('SELECT id FROM shadow_v2.history_jobs')
        self.assertTrue(self.scalar('SELECT shadow_v2.history_retry(%s)',(job,)))
        self.assertEqual(len(self.claim()),1)

    def test_recent_missing_and_unknown_timestamp_remain_retryable(self):
        self.enqueue();self.age(6.999)
        self.c.execute('UPDATE shadow_v2.control SET checkpoint_score=2000')
        self.assertEqual(self.record_failure(kind='source_missing',message='source returned missing parent')['state'],'retry')
        self.c.execute("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()")
        self.c.execute('UPDATE blocks SET timestamp_ms=NULL')
        self.assertEqual(self.record_failure(kind='source_missing',message='source returned missing parent')['state'],'retry')

    def test_old_network_error_is_not_treated_as_missing(self):
        self.enqueue();self.age(8)
        self.c.execute('UPDATE shadow_v2.control SET checkpoint_score=2000')
        row=self.record_failure(message='source_unavailable: connection refused')
        self.assertEqual((row['state'],row['error_kind']),('retry','source_unavailable'))

    def test_missing_old_family_keeps_unrelated_recent_job_eligible(self):
        self.enqueue();self.age(8)
        self.c.execute('UPDATE indexer_deferred_decodes SET covenant_ids=ARRAY[%s]',(H1,))
        self.c.execute('UPDATE shadow_v2.control SET checkpoint_score=2000')
        self.record_failure(kind='source_missing',message='source returned missing parent')
        self.enqueue(2)
        jobs=self.claim()
        self.assertEqual(len(jobs),1)
        self.assertEqual(self.scalar("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE state='preparing'"),2)
        self.assertEqual(self.scalar("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'"),2)

    def test_old_scheduling_yield_never_becomes_missing_source(self):
        self.enqueue();self.age(8)
        self.c.execute('UPDATE shadow_v2.control SET checkpoint_score=2000')
        for _ in range(4):
            row=self.record_failure()
            self.assertEqual((row['state'],row['error_kind']),('retry','evidence_pending'))
            self.c.execute("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()")
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.history_receipts'),0)

    def test_absence_does_not_park_immature_old_job(self):
        self.enqueue();self.age(8)
        for _ in range(4):
            row=self.record_failure(kind='source_missing',message='source returned missing parent')
            self.assertEqual((row['state'],row['error_kind']),('retry','source_missing'))
            self.c.execute("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()")

if __name__=='__main__':unittest.main()
