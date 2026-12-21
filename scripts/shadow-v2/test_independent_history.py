"""History coordination contracts, using disposable databases only."""
import unittest
from pathlib import Path
import psycopg
from psycopg.types.json import Jsonb
from test_worker_split import WorkerSplit,H0,H1,ROOT

class History(WorkerSplit):
    # Do not inherit the unrelated split test methods into this suite.
    def setUp(self):
        super().setUp()
        self.c.execute("CREATE TABLE blocks(hash bytea PRIMARY KEY,blue_score bigint,timestamp_ms bigint,is_chain_block boolean)")
        self.c.execute("INSERT INTO blocks VALUES(%s,10,(extract(epoch from clock_timestamp())*1000)::bigint,true)",(H0,))
        self.c.execute("CREATE TABLE indexer_deferred_decodes(sequence bigint PRIMARY KEY,txid bytea,block_hash bytea,blue_score bigint,status text,reason text,raw_transaction jsonb,covenant_ids bytea[] NOT NULL DEFAULT '{}',attempts integer DEFAULT 0,next_retry_at_ms bigint DEFAULT 0,last_error text,decoded_at_ms bigint)")
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/012_independent_history.sql').read_text())
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/014_history_ready_claim.sql').read_text())
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/019_history_active_capacity.sql').read_text())
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/020_history_ready_frontier.sql').read_text())
        self.c.execute("UPDATE shadow_v2.history_control SET mode='prepare',decoder_revision='fixture'")

    def enqueue(self,n=1):
        self.c.execute("INSERT INTO indexer_deferred_decodes(sequence,txid,block_hash,blue_score,status,reason,raw_transaction,attempts) VALUES(%s,%s,%s,1,'pending','identity_dependency:parent','{}',2)",(n,n.to_bytes(32,'big'),H0))
        return self.scalar("SELECT shadow_v2.history_discover('fixture',16)")

    def claim(self,owner='worker'):
        return self.c.execute("SELECT id,lease_epoch FROM shadow_v2.history_claim(%s,2)",(owner,)).fetchall()

    def test_large_blocked_family_does_not_hide_unrelated_ready_jobs(self):
        # A missing root and 60,000 descendants must not prevent unrelated work.
        self.c.execute("INSERT INTO indexer_deferred_decodes(sequence,txid,block_hash,blue_score,status,reason,raw_transaction,covenant_ids) SELECT n,decode(lpad(to_hex(n),64,'0'),'hex'),%s,1,'pending','identity_dependency:parent','{}',CASE WHEN n<=60001 THEN ARRAY[%s] ELSE '{}'::bytea[] END FROM generate_series(1,60003) n",(H0,H1))
        self.c.execute("INSERT INTO shadow_v2.history_jobs(obligation_sequence,decoder_revision,txid,block_hash) SELECT sequence,'fixture',txid,block_hash FROM indexer_deferred_decodes")
        self.c.execute("UPDATE shadow_v2.history_jobs SET state='retry',next_attempt_at=clock_timestamp()+interval '1 hour' WHERE obligation_sequence=1")
        self.c.execute("ANALYZE indexer_deferred_decodes; ANALYZE shadow_v2.history_jobs")
        self.c.execute("SET statement_timeout='10s'")
        try:
            self.assertEqual(len(self.claim()),2)
        finally:
            self.c.execute("SET statement_timeout=0")
        self.assertEqual(self.c.execute("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE state='preparing' ORDER BY obligation_sequence").fetchall(),[(60002,),(60003,)])
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.history_jobs WHERE state='pending'"),60000)
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.history_receipts"),0)

    def test_multiple_families_require_all_predecessors_and_ignore_resolved_ones(self):
        for n in range(1,6):self.enqueue(n)
        self.c.execute("UPDATE indexer_deferred_decodes SET covenant_ids=CASE WHEN sequence=1 THEN ARRAY[%s] WHEN sequence=2 THEN ARRAY[%s] WHEN sequence=3 THEN ARRAY[%s,%s,%s] ELSE '{}'::bytea[] END",(H0,H1,H0,H1,H1))
        self.c.execute("UPDATE indexer_deferred_decodes SET status='resolved' WHERE sequence=1")
        self.c.execute("UPDATE shadow_v2.history_jobs SET state='complete' WHERE obligation_sequence=1")
        self.c.execute("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()+interval '1 hour' WHERE obligation_sequence=2")
        self.assertEqual(len(self.claim()),2)
        self.assertEqual(self.c.execute("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE state='preparing' ORDER BY obligation_sequence").fetchall(),[(4,),(5,)])
        self.assertEqual(self.scalar("SELECT state FROM shadow_v2.history_jobs WHERE obligation_sequence=3"),'pending')

    def scoped_setup(self):
        self.c.execute("CREATE TABLE covenant_utxos(txid bytea,vout integer,PRIMARY KEY(txid,vout))")
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/021_history_scoped_probe.sql').read_text())

    def test_scoped_probe_leases_known_inputs_without_clearing_missing_root(self):
        self.scoped_setup()
        for n in range(1,5):self.enqueue(n)
        self.c.execute("UPDATE indexer_deferred_decodes SET covenant_ids=ARRAY[%s] WHERE sequence<=3",(H1,))
        self.c.execute("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()+interval '1 hour' WHERE obligation_sequence=1")
        parent=bytes([8])*32
        self.c.execute("INSERT INTO covenant_utxos SELECT %s,n FROM generate_series(0,2)n",(parent,))
        raw={'inputs':[{'previous_outpoint_hash':parent.hex(),'previous_outpoint_index':str(n)} for n in range(3)]}
        self.c.execute("UPDATE indexer_deferred_decodes SET raw_transaction=%s WHERE sequence=3",(Jsonb(raw),))
        self.assertEqual(len(self.claim()),2)
        self.assertEqual(self.c.execute("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE state='preparing' ORDER BY obligation_sequence").fetchall(),[(3,),(4,)])
        self.assertEqual(self.scalar("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'"),4)
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.history_receipts"),0)

    def test_scoped_probe_is_bounded_and_advances_past_bad_candidates(self):
        self.scoped_setup()
        for n in range(1,132):self.enqueue(n)
        self.c.execute("UPDATE indexer_deferred_decodes SET covenant_ids=ARRAY[%s]",(H1,))
        self.c.execute("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()+interval '1 hour' WHERE obligation_sequence=1")
        parent=bytes([8])*32
        self.c.execute("INSERT INTO covenant_utxos VALUES(%s,0)",(parent,))
        bad={'inputs':[{'previous_outpoint_hash':'not-hex','previous_outpoint_index':'999999999999999999999'}]}
        good={'inputs':[{'previous_outpoint_hash':parent.hex(),'previous_outpoint_index':'0'}]}
        self.c.execute("UPDATE indexer_deferred_decodes SET raw_transaction=%s",(Jsonb(bad),))
        self.c.execute("UPDATE indexer_deferred_decodes SET raw_transaction=%s WHERE sequence=131",(Jsonb(good),))
        self.assertEqual(self.claim(),[])
        self.assertEqual(self.scalar("SELECT probe_after FROM shadow_v2.history_control"),65)
        self.assertEqual(self.claim(),[])
        self.assertEqual(len(self.claim()),1)
        self.assertEqual(self.scalar("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE state='preparing'"),131)

    def test_scoped_probe_revisits_old_work_while_new_jobs_arrive(self):
        self.scoped_setup()
        for n in range(1,132):self.enqueue(n)
        self.c.execute("UPDATE indexer_deferred_decodes SET covenant_ids=ARRAY[%s]",(H1,))
        self.c.execute("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()+interval '1 hour' WHERE obligation_sequence=1")
        self.assertEqual(self.claim(),[])
        parent=bytes([8])*32
        self.c.execute("INSERT INTO covenant_utxos VALUES(%s,0)",(parent,))
        raw={'inputs':[{'previous_outpoint_hash':parent.hex(),'previous_outpoint_index':'0'}]}
        self.c.execute("UPDATE indexer_deferred_decodes SET raw_transaction=%s WHERE sequence=3",(Jsonb(raw),))
        claimed=[]
        for cycle in range(5):
            # More than a page arrives on every attempt; a moving high-water mark
            # would never revisit the newly ready old transaction.
            for n in range(132+cycle*65,197+cycle*65):self.enqueue(n)
            self.c.execute("UPDATE indexer_deferred_decodes SET covenant_ids=ARRAY[%s] WHERE sequence>=132",(H1,))
            claimed=self.claim()
            if claimed:break
        self.assertEqual(len(claimed),1)
        self.assertEqual(self.scalar("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE state='preparing'"),3)

    def test_parent_collection_is_leased_bounded_and_not_canonical(self):
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/018_history_parent_evidence.sql').read_text())
        self.enqueue(1); self.enqueue(2)
        parent=bytes([7])*32
        raw={'inputs':[{'previous_outpoint_hash':parent.hex()}]}
        self.c.execute("UPDATE indexer_deferred_decodes SET raw_transaction=%s WHERE sequence=1",(Jsonb(raw),))
        (job,epoch),other=self.claim()
        body=Jsonb({'transaction_id':parent.hex(),'outputs':[]})
        query="SELECT shadow_v2.history_store_parent(%s,%s,'worker',%s,%s,'https://source.example')"
        self.assertFalse(self.scalar(query,(job,epoch+1,parent,body)))
        self.assertTrue(self.scalar(query,(job,epoch,parent,body)))
        self.assertTrue(self.scalar(query,(job,epoch,parent,body)))
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.history_parent_bodies'),1)
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.history_receipts'),0)
        self.assertIsNone(self.scalar('SELECT active_plan FROM shadow_v2.control'))
        self.scalar("SELECT shadow_v2.history_failed(%s,%s,'worker','source_unavailable','other parent absent')",(job,epoch))
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.history_parent_bodies'),1)
        self.assertTrue(self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{}','{}',0)",other))

    def test_parent_cache_upgrade_preserves_existing_evidence(self):
        migration=(ROOT/'crates/tn12-indexer-db/shadow-migrations/018_history_parent_evidence.sql').read_text()
        self.c.execute(migration)
        self.c.execute("ALTER TABLE shadow_v2.history_parent_bodies DROP COLUMN body_bytes")
        parent=bytes([7])*32
        body=Jsonb({'transaction_id':parent.hex(),'outputs':[]})
        self.c.execute("INSERT INTO shadow_v2.history_parent_bodies(txid,body,source) VALUES(%s,%s,'fixture')",(parent,body))
        self.c.execute(migration)
        self.c.execute(migration)
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.history_parent_bodies"),1)
        self.assertTrue(self.scalar("SELECT body_bytes=octet_length(body::text) FROM shadow_v2.history_parent_bodies"))

    def test_parent_frontier_survives_retry_and_rejects_expired_owner(self):
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/018_history_parent_evidence.sql').read_text())
        self.enqueue();job,epoch=self.claim()[0]
        q="SELECT shadow_v2.history_parent_cursor(%s,%s,'worker',%s)"
        self.assertTrue(self.scalar(q,(job,epoch,2)))
        self.c.execute("UPDATE shadow_v2.history_jobs SET lease_until=clock_timestamp()-interval '1 second'")
        self.assertFalse(self.scalar(q,(job,epoch,3)))
        new_job,new_epoch=self.claim()[0]
        self.assertEqual(new_job,job)
        self.assertEqual(self.scalar("SELECT parent_scan_offset FROM shadow_v2.history_jobs WHERE id=%s",(job,)),2)
        self.assertFalse(self.scalar(q,(job,epoch,0)))
        self.assertTrue(self.scalar(q,(job,new_epoch,0)))

    def test_parent_page_yields_without_failure_backoff(self):
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/018_history_parent_evidence.sql').read_text())
        self.enqueue();job,epoch=self.claim()[0]
        self.assertFalse(self.scalar("SELECT shadow_v2.history_parent_continue(%s,%s,'worker')",(job,epoch)))
        self.scalar("SELECT shadow_v2.history_parent_cursor(%s,%s,'worker',2)",(job,epoch))
        self.assertTrue(self.scalar("SELECT shadow_v2.history_parent_continue(%s,%s,'worker')",(job,epoch)))
        self.assertFalse(self.scalar("SELECT shadow_v2.history_failed(%s,%s,'worker','source_unavailable','old attempt')",(job,epoch)))
        self.assertEqual(self.scalar("SELECT state FROM shadow_v2.history_jobs WHERE id=%s",(job,)),'pending')
        self.assertTrue(self.scalar("SELECT next_attempt_at<clock_timestamp()+interval '1 second' FROM shadow_v2.history_jobs WHERE id=%s",(job,)))
        self.assertEqual(self.scalar("SELECT parent_scan_offset FROM shadow_v2.history_jobs WHERE id=%s",(job,)),2)

    def test_claim_does_not_spend_leases_on_blocked_family_children(self):
        for n in range(1, 103):
            self.enqueue(n)
        family = bytes([7]) * 32
        self.c.execute("UPDATE indexer_deferred_decodes SET covenant_ids=ARRAY[%s] WHERE sequence<=101", (family,))
        # Put 100 blocked children before their root in the retry queue.
        self.c.execute("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()-interval '1 hour' WHERE obligation_sequence BETWEEN 2 AND 101")
        claimed = self.claim()
        selected = self.c.execute("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE state='preparing' ORDER BY obligation_sequence").fetchall()
        self.assertEqual(selected, [(1,), (102,)])
        self.assertEqual(len(claimed), 2)
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.history_jobs WHERE obligation_sequence BETWEEN 2 AND 101 AND state='pending' AND attempts=2"), 100)
        # Resolve the root as a canonical commit would. The next child can now
        # acquire a lease, without rewriting the remaining jobs or retry dates.
        self.c.execute("UPDATE indexer_deferred_decodes SET status='resolved' WHERE sequence=1")
        self.c.execute("UPDATE shadow_v2.history_jobs SET state='complete',lease_until=NULL WHERE obligation_sequence IN (1,102)")
        self.assertEqual(len(self.claim()), 1)
        self.assertEqual(self.scalar("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE state='preparing'"), 2)

    def test_family_filter_preserves_retry_dates_and_unknown_families(self):
        self.enqueue(1); self.enqueue(2); self.enqueue(3)
        family = bytes([9]) * 32
        self.c.execute("UPDATE indexer_deferred_decodes SET covenant_ids=ARRAY[%s] WHERE sequence IN (1,2)", (family,))
        self.c.execute("UPDATE shadow_v2.history_jobs SET state='retry',next_attempt_at=clock_timestamp()+interval '1 hour' WHERE obligation_sequence=1")
        self.assertEqual(len(self.claim()), 1)
        self.assertEqual(self.scalar("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE state='preparing'"), 3)
        self.assertEqual(self.scalar("SELECT state FROM shadow_v2.history_jobs WHERE obligation_sequence=2"), 'pending')

    def test_family_frontier_matches_overlap_predicate_across_bridged_families(self):
        for n in range(1, 21):
            self.enqueue(n)
        for n in range(1, 21):
            families = [bytes([n % 5]) * 32, bytes([(n + 1) % 5]) * 32] if n % 4 else []
            self.c.execute("UPDATE indexer_deferred_decodes SET covenant_ids=%s WHERE sequence=%s", (families,n))
        self.c.execute("UPDATE indexer_deferred_decodes SET status='resolved' WHERE sequence IN (1,2)")
        # Drain only the scheduler leases, leaving obligations pending, to compare
        # every eligible row rather than just the first pair.
        expected = self.c.execute("SELECT d.sequence FROM indexer_deferred_decodes d WHERE d.status='pending' AND NOT EXISTS (SELECT 1 FROM indexer_deferred_decodes p WHERE p.status='pending' AND p.sequence<d.sequence AND p.covenant_ids && d.covenant_ids) ORDER BY d.sequence").fetchall()
        selected = []
        while self.claim():
            selected += self.c.execute("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE state='preparing'").fetchall()
            self.c.execute("UPDATE shadow_v2.history_jobs SET state='complete',lease_until=NULL WHERE state='preparing'")
        self.assertEqual(sorted(selected), expected)

    def test_preparation_runs_despite_stale_live_pressure(self):
        self.enqueue()
        self.c.execute("UPDATE shadow_v2.history_control SET pause_reason='live_pressure',healthy_since=NULL,last_sample_at=NULL")
        self.assertEqual(len(self.claim()),1)
        self.assertIsNone(self.scalar('SELECT active_plan FROM shadow_v2.control'))

    def test_discovery_idempotent_and_keeps_old_attempts(self):
        self.enqueue()
        self.scalar("SELECT shadow_v2.history_discover('fixture',16)")
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.history_jobs'),1)
        self.assertEqual(self.scalar('SELECT attempts FROM shadow_v2.history_jobs'),2)
        self.assertEqual(self.scalar('SELECT checkpoint_score FROM shadow_v2.control'),10)
        self.assertIsNone(self.scalar('SELECT active_plan FROM shadow_v2.control'))

    def test_expired_lease_cannot_publish_after_takeover(self):
        self.enqueue();job,epoch=self.claim()[0]
        self.c.execute("UPDATE shadow_v2.history_jobs SET lease_until=clock_timestamp()-interval '1 second'")
        other,new_epoch=self.claim()[0]
        self.assertEqual(other,job);self.assertGreater(new_epoch,epoch)
        self.assertFalse(self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{}','{}',0)",(job,epoch)))
        self.assertTrue(self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{}','{}',0)",(job,new_epoch)))

    def test_retry_does_not_block_another_job(self):
        self.enqueue(1);self.enqueue(2)
        claimed=self.claim();self.assertEqual(len(claimed),2)
        job,epoch=claimed[0]
        self.scalar("SELECT shadow_v2.history_failed(%s,%s,'worker','source_unavailable','missing parent')",(job,epoch))
        other,e=claimed[1]
        self.assertTrue(self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{}','{}',0)",(other,e)))
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.history_jobs WHERE state='prepared'"),1)
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.history_jobs WHERE state='retry'"),1)

    def test_repeated_same_failure_requires_review(self):
        self.enqueue();job=0
        for _ in range(3):
            job,epoch=self.claim()[0]
            self.scalar("SELECT shadow_v2.history_failed(%s,%s,'worker','database','same failure')",(job,epoch))
            self.c.execute("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp() WHERE id=%s",(job,))
        self.assertEqual(self.scalar('SELECT state FROM shadow_v2.history_jobs WHERE id=%s',(job,)),'needs_review')
        self.assertEqual(self.scalar("SELECT status FROM indexer_deferred_decodes"),'pending')

    def test_source_absence_stays_unverified_without_review_loop(self):
        self.enqueue()
        for _ in range(4):
            job,epoch=self.claim()[0]
            self.scalar("SELECT shadow_v2.history_failed(%s,%s,'worker','source_unavailable','pruned')",(job,epoch))
            self.c.execute('UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()')
        self.assertEqual(self.scalar('SELECT state FROM shadow_v2.history_jobs'),'retry')
        self.assertIsNone(self.scalar('SELECT active_plan FROM shadow_v2.control'))

    def test_completed_and_missing_jobs_do_not_block_discovery(self):
        self.c.execute("UPDATE shadow_v2.history_control SET job_limit=1")
        self.enqueue(1)
        self.c.execute("UPDATE shadow_v2.history_jobs SET state='complete' WHERE obligation_sequence=1")
        self.c.execute("UPDATE indexer_deferred_decodes SET status='resolved' WHERE sequence=1")
        self.enqueue(2)
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.history_jobs"),2)
        self.c.execute("UPDATE shadow_v2.history_jobs SET state='retry',error_kind='evidence_pending' WHERE obligation_sequence=2")
        self.enqueue(3)
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.history_jobs"),3)
        self.assertEqual(self.scalar("SELECT status FROM indexer_deferred_decodes WHERE sequence=2"),'pending')
        self.assertEqual(self.scalar("SELECT state FROM shadow_v2.history_jobs WHERE obligation_sequence=1"),'complete')
        self.assertIsNone(self.scalar("SELECT active_plan FROM shadow_v2.control"))

    def test_work_limit_counts_prepared_and_live_leases_only(self):
        self.enqueue(1); self.enqueue(2); self.enqueue(3)
        self.c.execute("UPDATE shadow_v2.history_control SET job_limit=1")
        claimed=self.claim(); self.assertEqual(len(claimed),1)
        self.assertEqual(self.claim('other'),[])
        self.assertTrue(self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{}','{}',0)",claimed[0]))
        self.assertEqual(self.claim('other'),[])
        self.c.execute("UPDATE shadow_v2.history_jobs SET state='retry',next_attempt_at=clock_timestamp()+interval '1 hour' WHERE id=%s",(claimed[0][0],))
        self.assertEqual(len(self.claim('other')),1)

    def test_expired_preparation_frees_work_slot_without_losing_job(self):
        self.enqueue(); self.c.execute("UPDATE shadow_v2.history_control SET job_limit=1")
        job,epoch=self.claim()[0]
        self.c.execute("UPDATE shadow_v2.history_jobs SET lease_until=clock_timestamp()-interval '1 second'")
        replacement,new_epoch=self.claim('replacement')[0]
        self.assertEqual(replacement,job);self.assertGreater(new_epoch,epoch)
        self.assertFalse(self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{}','{}',0)",(job,epoch)))

    def test_capacity_stops_preparation_without_deleting_jobs(self):
        self.enqueue();job,epoch=self.claim()[0]
        self.c.execute('UPDATE shadow_v2.history_control SET byte_limit=1024')
        with self.assertRaisesRegex(psycopg.Error,'history evidence capacity'):
            self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker',%s,'{}',0)",(job,epoch,Jsonb({'x':'x'*2048})))
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.history_jobs'),1)
        self.assertEqual(self.scalar('SELECT retained_bytes FROM shadow_v2.history_control'),0)
        self.assertIsNone(self.scalar('SELECT active_plan FROM shadow_v2.control'))

    def test_repair_transaction_rollback_leaves_no_global_plan(self):
        self.enqueue()
        with self.assertRaises(RuntimeError):
            with self.c.transaction():
                epoch=self.scalar("SELECT shadow_v2.acquire('history')")
                plan=self.scalar("SELECT shadow_v2.begin_canonical(%s,%s,%s,10,'[]')",(epoch,H0,H0))
                self.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
                self.c.execute("INSERT INTO fixture VALUES(1,'repair')")
                raise RuntimeError('crash before commit')
        self.assertIsNone(self.scalar('SELECT active_plan FROM shadow_v2.control'))
        self.assertIsNone(self.scalar('SELECT owner_id FROM shadow_v2.control'))
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.plans'),0)
        self.assertEqual(self.scalar('SELECT count(*) FROM fixture'),0)

    def test_worker_cannot_write_live_state_receipt_or_mode(self):
        self.c.execute('SET ROLE markets_history_worker')
        try:
            for query in ["UPDATE shadow_v2.control SET checkpoint_score=999", "INSERT INTO fixture VALUES(1,'bad')", "UPDATE shadow_v2.history_control SET mode='apply'", "INSERT INTO shadow_v2.history_receipts VALUES(1,1,'x',clock_timestamp())"]:
                with self.assertRaises(psycopg.errors.InsufficientPrivilege): self.c.execute(query)
            self.assertIsNotNone(self.c.execute('SELECT * FROM shadow_v2.history_status()').fetchone())
        finally:self.c.execute('RESET ROLE')

    def test_null_limits_and_decoder_spam_are_rejected(self):
        for query in ["SELECT shadow_v2.history_discover('fixture',NULL)","SELECT * FROM shadow_v2.history_claim('worker',NULL)","SELECT shadow_v2.history_discover('unapproved',16)"]:
            with self.assertRaises(psycopg.Error):self.c.execute(query)

    def test_global_lease_cap_does_not_limit_durable_backlog(self):
        for n in range(1,5):self.enqueue(n)
        self.assertEqual(len(self.claim()),2)
        self.assertEqual(self.claim('another-worker'),[])
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.history_jobs WHERE state='preparing'"),2)
        self.c.execute('UPDATE shadow_v2.history_control SET job_limit=4')
        self.enqueue(5)
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.history_jobs'),5)
        self.assertIsNone(self.scalar('SELECT last_error FROM shadow_v2.history_control'))
        status=self.scalar('SELECT shadow_v2.history_status()')
        self.assertEqual(status['workLimit'],4)
        self.assertEqual(status['activeWork'],2)

    def test_admission_failures_survive_repreparation_and_need_review(self):
        self.enqueue()
        for _ in range(3):
            job,epoch=self.claim()[0]
            self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{}','{}',0)",(job,epoch))
            self.scalar("SELECT shadow_v2.history_admission_failed(%s,'unexpected','same commit failure')",(job,))
            self.c.execute('UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()')
        self.assertEqual(self.scalar('SELECT state FROM shadow_v2.history_jobs'),'needs_review')
        self.assertTrue(self.scalar('SELECT shadow_v2.history_retry(%s)',(job,)))
        self.assertEqual(self.scalar('SELECT state FROM shadow_v2.history_jobs'),'pending')
        self.assertIsNone(self.scalar('SELECT evidence FROM shadow_v2.history_jobs'))

    def test_status_role_can_observe_but_cannot_prepare_or_write(self):
        self.c.execute('SET ROLE markets_history_observer')
        try:
            self.assertEqual(self.scalar("SELECT shadow_v2.history_status()->>'coverageStatus'"),'incomplete')
            for query in ["SELECT shadow_v2.history_discover('fixture',1)","SELECT * FROM shadow_v2.history_jobs","UPDATE shadow_v2.history_control SET mode='apply'"]:
                with self.assertRaises(psycopg.errors.InsufficientPrivilege):self.c.execute(query)
        finally:self.c.execute('RESET ROLE')

    def test_locked_worker_does_not_block_canonical_pressure_sampling(self):
        import psycopg.conninfo
        conninfo=psycopg.conninfo.make_conninfo(self.dsn,dbname=self.name)
        with psycopg.connect(conninfo) as blocker:
            blocker.execute('SELECT 1 FROM shadow_v2.history_control FOR UPDATE')
            with self.assertRaises(psycopg.errors.LockNotAvailable):self.scalar('SELECT shadow_v2.history_sample()')

    def test_live_resolution_and_reacceptance_reconcile_jobs(self):
        self.enqueue();job,epoch=self.claim()[0]
        self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{}','{}',0)",(job,epoch))
        self.c.execute("UPDATE indexer_deferred_decodes SET status='resolved'")
        self.scalar("SELECT shadow_v2.history_discover('fixture',16)")
        self.assertEqual(self.scalar('SELECT state FROM shadow_v2.history_jobs'),'superseded')
        self.assertEqual(self.scalar('SELECT retained_bytes FROM shadow_v2.history_control'),0)
        self.c.execute("UPDATE indexer_deferred_decodes SET status='pending'")
        self.scalar("SELECT shadow_v2.history_discover('fixture',16)")
        self.assertEqual(self.scalar('SELECT state FROM shadow_v2.history_jobs'),'pending')
        self.assertIsNone(self.scalar('SELECT active_plan FROM shadow_v2.control'))

    def test_source_outage_during_admission_stays_unverified(self):
        self.enqueue()
        for _ in range(4):
            job,epoch=self.claim()[0]
            self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{}','{}',0)",(job,epoch))
            self.scalar("SELECT shadow_v2.history_admission_failed(%s,'source_unavailable','node offline')",(job,))
            self.c.execute('UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()')
        self.assertEqual(self.scalar('SELECT state FROM shadow_v2.history_jobs'),'retry')
        self.assertEqual(self.scalar("SELECT shadow_v2.history_status()->>'coverageStatus'"),'incomplete')
        self.assertIsNone(self.scalar('SELECT active_plan FROM shadow_v2.control'))

    def test_provisioned_worker_and_api_have_only_intended_access(self):
        import sys,uuid,secrets
        from psycopg import sql
        sys.path.insert(0,str(ROOT/'scripts/hetzner'))
        from provision_history_roles import provision
        suffix=uuid.uuid4().hex
        worker='history_test_'+suffix
        api='history_api_'+suffix
        self.c.execute('CREATE TABLE covenant_utxos(txid bytea)')
        self.c.execute(sql.SQL('CREATE ROLE {} NOLOGIN NOINHERIT').format(sql.Identifier(api)))
        try:
            instance=self.scalar('SELECT instance_id::text FROM shadow_v2.identity')
            provision(self.c,instance,worker,api,secrets.token_urlsafe(24))
            self.c.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(worker)))
            self.assertFalse(self.scalar("SELECT has_table_privilege(current_user,'shadow_v2.control','UPDATE')"))
            self.assertEqual(self.scalar("SELECT shadow_v2.history_status()->>'coverageStatus'"),'incomplete')
            self.c.execute('RESET ROLE')
            self.c.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(api)))
            self.assertEqual(self.scalar("SELECT shadow_v2.history_status()->>'mode'"),'prepare')
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):self.scalar("SELECT shadow_v2.history_claim('bad',1)")
        finally:
            self.c.execute('RESET ROLE')
            for role in [worker,api]:
                self.c.execute(sql.SQL('DROP OWNED BY {}').format(sql.Identifier(role)))
                self.c.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))

    def test_worker_can_inspect_startup_guard_inventory_but_cannot_change_it(self):
        self.c.execute('SET ROLE markets_history_worker')
        try:
            self.assertGreater(self.scalar('SELECT count(*) FROM shadow_v2.guarded_tables'),0)
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                self.c.execute('DELETE FROM shadow_v2.guarded_tables')
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                self.scalar("SELECT shadow_v2.acquire('worker')")
        finally:self.c.execute('RESET ROLE')

    def test_disabled_worker_claims_nothing(self):
        self.enqueue();self.c.execute("UPDATE shadow_v2.history_control SET mode='disabled'")
        self.assertEqual(self.claim(),[])

    def test_migration_rejects_an_administrator_who_is_not_canonical_owner(self):
        import uuid
        from psycopg import sql
        role='history_admin_'+uuid.uuid4().hex
        self.c.execute(sql.SQL('CREATE ROLE {} NOLOGIN SUPERUSER').format(sql.Identifier(role)))
        try:
            self.c.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(role)))
            with self.assertRaisesRegex(psycopg.Error,'canonical table owner'):
                self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/012_independent_history.sql').read_text())
        finally:
            self.c.execute('RESET ROLE')
            self.c.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))
        self.assertEqual(self.scalar("SELECT pg_get_userbyid(relowner)=current_user FROM pg_class WHERE oid='shadow_v2.history_jobs'::regclass"),True)

    def test_decoder_change_fences_old_proofs_and_keeps_committed_receipts(self):
        for n in range(1,4):self.enqueue(n)
        (prepared,prepared_epoch),(leased,lease_epoch)=self.claim()
        self.assertTrue(self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{\"proof\":1}','{\"state\":1}',0)",(prepared,prepared_epoch)))
        completed,completed_epoch=self.claim()[0]
        epoch,plan=self.begin()
        self.finish(epoch,plan)
        self.c.execute("INSERT INTO shadow_v2.history_receipts(job_id,plan_id,evidence_digest) VALUES(%s,%s,'committed')",(completed,plan))
        self.c.execute("UPDATE shadow_v2.history_jobs SET state='complete' WHERE id=%s",(completed,))
        receipt=self.scalar('SELECT to_jsonb(r) FROM shadow_v2.history_receipts r WHERE job_id=%s',(completed,))
        complete_job=self.scalar('SELECT to_jsonb(j) FROM shadow_v2.history_jobs j WHERE id=%s',(completed,))
        self.assertGreater(self.scalar('SELECT retained_bytes FROM shadow_v2.history_control'),0)
        self.scalar("SELECT shadow_v2.history_set_decoder('next-decoder')")
        self.assertEqual(self.scalar('SELECT retained_bytes FROM shadow_v2.history_control'),0)
        self.assertEqual(self.scalar('SELECT mode FROM shadow_v2.history_control'),'disabled')
        for job,old_epoch in [(prepared,prepared_epoch),(leased,lease_epoch)]:
            self.assertTrue(self.scalar("SELECT state='superseded' AND evidence IS NULL AND affected IS NULL AND evidence_digest IS NULL AND lease_owner IS NULL AND lease_until IS NULL AND lease_epoch>%s FROM shadow_v2.history_jobs WHERE id=%s",(old_epoch,job)))
            self.assertFalse(self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{}','{}',0)",(job,old_epoch)))
        self.assertEqual(self.scalar('SELECT to_jsonb(r) FROM shadow_v2.history_receipts r WHERE job_id=%s',(completed,)),receipt)
        self.assertEqual(self.scalar('SELECT to_jsonb(j) FROM shadow_v2.history_jobs j WHERE id=%s',(completed,)),complete_job)
        # A repeat migration with the same decoder must preserve active mode.
        self.c.execute("UPDATE shadow_v2.history_control SET mode='prepare'")
        self.scalar("SELECT shadow_v2.history_set_decoder('next-decoder')")
        self.assertEqual(self.scalar('SELECT mode FROM shadow_v2.history_control'),'prepare')
        self.scalar("SELECT shadow_v2.history_discover('next-decoder',16)")
        self.assertEqual(self.scalar("SELECT count(*) FROM shadow_v2.history_jobs WHERE decoder_revision='next-decoder'"),3)

    def test_same_decoder_migration_retires_legacy_jobs_without_resetting_progress(self):
        for n in range(1,3):self.enqueue(n)
        (prepared,prepared_epoch),(leased,lease_epoch)=self.claim()
        self.assertTrue(self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{\"proof\":1}','{\"state\":1}',0)",(prepared,prepared_epoch)))
        # Simulate the old migration: update the decoder without cleanup.
        self.c.execute("UPDATE shadow_v2.history_control SET decoder_revision='next-decoder',mode='prepare',scan_cursor=2")
        self.assertGreater(self.scalar('SELECT retained_bytes FROM shadow_v2.history_control'),0)
        self.scalar("SELECT shadow_v2.history_set_decoder('next-decoder')")
        self.assertEqual(self.scalar('SELECT retained_bytes FROM shadow_v2.history_control'),0)
        self.assertTrue(self.scalar("SELECT mode='prepare' AND scan_cursor=2 FROM shadow_v2.history_control"))
        for job,epoch in [(prepared,prepared_epoch),(leased,lease_epoch)]:
            self.assertTrue(self.scalar("SELECT state='superseded' AND evidence IS NULL AND affected IS NULL AND lease_owner IS NULL AND lease_until IS NULL AND lease_epoch>%s FROM shadow_v2.history_jobs WHERE id=%s",(epoch,job)))
            self.assertFalse(self.scalar("SELECT shadow_v2.history_prepared(%s,%s,'worker','{}','{}',0)",(job,epoch)))

    def test_workers_and_observers_cannot_change_approved_decoder(self):
        for role in ['markets_history_worker','markets_history_observer']:
            self.c.execute('SET ROLE '+role)
            try:
                with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                    self.scalar("SELECT shadow_v2.history_set_decoder('unapproved')")
            finally:self.c.execute('RESET ROLE')

# Keep the fixture helpers, not its inherited tests.
for name in dir(WorkerSplit):
    if name.startswith('test_') and name not in History.__dict__:
        setattr(History,name,None)
del WorkerSplit
if __name__=='__main__':unittest.main()
