-- Additive, explicit migration. No canonical records or cursors are changed.
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_class WHERE oid='shadow_v2.control'::regclass AND pg_get_userbyid(relowner)=current_user) THEN
  RAISE EXCEPTION 'history migration requires the canonical table owner';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM shadow_v2.identity WHERE format_version=2 AND network='testnet-10') THEN
  RAISE EXCEPTION 'independent history requires TN10 format 2';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='markets_history_worker') THEN
  BEGIN CREATE ROLE markets_history_worker NOLOGIN; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END;
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='markets_history_observer') THEN
  BEGIN CREATE ROLE markets_history_observer NOLOGIN; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END;
 END IF;
END $$;
-- The CLI builds this concurrently before the transactional schema phase.
CREATE INDEX IF NOT EXISTS history_pending_inputs ON public.indexer_deferred_decodes
 USING gin ((lower((raw_transaction->'inputs')::text)::jsonb) jsonb_path_ops) WHERE status='pending';
CREATE TABLE IF NOT EXISTS shadow_v2.history_control (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 mode text NOT NULL DEFAULT 'disabled' CHECK(mode IN ('disabled','prepare','apply')),
 scan_cursor bigint NOT NULL DEFAULT 0, decoder_revision text NOT NULL DEFAULT '',
 job_limit integer NOT NULL DEFAULT 10000 CHECK(job_limit BETWEEN 1 AND 100000),
 heartbeat_at timestamptz, last_error text, pause_reason text,
 retained_bytes bigint NOT NULL DEFAULT 0 CHECK(retained_bytes>=0),
 byte_limit bigint NOT NULL DEFAULT 1073741824 CHECK(byte_limit>0),
 healthy_since timestamptz, last_sample_at timestamptz,
 last_commit_at timestamptz, last_commit_sequence bigint NOT NULL DEFAULT 0
);
INSERT INTO shadow_v2.history_control(singleton) VALUES(true) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS shadow_v2.history_jobs (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 obligation_sequence bigint NOT NULL, decoder_revision text NOT NULL,
 txid bytea NOT NULL CHECK(octet_length(txid)=32), block_hash bytea NOT NULL CHECK(octet_length(block_hash)=32),
 state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','preparing','prepared','retry','needs_review','complete','superseded')),
 attempts integer NOT NULL DEFAULT 0, consecutive_failures integer NOT NULL DEFAULT 0,
 last_error text, error_kind text, next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 lease_owner text, lease_epoch bigint NOT NULL DEFAULT 0, lease_until timestamptz,
 evidence jsonb, affected jsonb, evidence_digest text, source_epoch bigint,
 prepared_at timestamptz, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(obligation_sequence,decoder_revision),
 CHECK(coalesce(octet_length(evidence::text),0)+coalesce(octet_length(affected::text),0)<=2097152)
);
CREATE INDEX IF NOT EXISTS history_due ON shadow_v2.history_jobs(next_attempt_at,id) WHERE state IN ('pending','retry','preparing');
CREATE INDEX IF NOT EXISTS history_prepared ON shadow_v2.history_jobs(prepared_at,id) WHERE state='prepared';
CREATE TABLE IF NOT EXISTS shadow_v2.history_receipts (
 job_id bigint PRIMARY KEY REFERENCES shadow_v2.history_jobs,
 plan_id bigint NOT NULL UNIQUE REFERENCES shadow_v2.plans,
 evidence_digest text NOT NULL, committed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS shadow_v2.history_pressure (
 observed_at timestamptz PRIMARY KEY DEFAULT clock_timestamp(),
 source_lag_ms bigint, serving_lag_ms bigint, healthy boolean NOT NULL
);
CREATE OR REPLACE FUNCTION shadow_v2.history_account() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE delta bigint;
BEGIN
 delta:=coalesce(octet_length(NEW.evidence::text),0)+coalesce(octet_length(NEW.affected::text),0)
       -coalesce(octet_length(OLD.evidence::text),0)-coalesce(octet_length(OLD.affected::text),0);
 UPDATE shadow_v2.history_control SET retained_bytes=retained_bytes+delta
 WHERE singleton AND retained_bytes+delta BETWEEN 0 AND byte_limit;
 IF NOT FOUND THEN RAISE EXCEPTION 'history evidence capacity exceeded'; END IF;
 RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS history_bytes ON shadow_v2.history_jobs;
CREATE TRIGGER history_bytes BEFORE INSERT OR UPDATE OF evidence,affected ON shadow_v2.history_jobs
FOR EACH ROW EXECUTE FUNCTION shadow_v2.history_account();
-- Decoder changes fence outstanding preparations and release obsolete proof
-- bytes without altering committed receipts or canonical state.
CREATE OR REPLACE FUNCTION shadow_v2.history_set_decoder(p_decoder text)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE c shadow_v2.history_control;
BEGIN
 IF p_decoder IS NULL OR length(p_decoder) NOT BETWEEN 1 AND 128 THEN
  RAISE EXCEPTION 'invalid history decoder';
 END IF;
 SELECT * INTO STRICT c FROM shadow_v2.history_control WHERE singleton FOR UPDATE;
 UPDATE shadow_v2.history_jobs j SET state='superseded',evidence=NULL,affected=NULL,
  evidence_digest=NULL,source_epoch=NULL,prepared_at=NULL,lease_owner=NULL,lease_until=NULL,
  lease_epoch=lease_epoch+1,updated_at=clock_timestamp()
 WHERE j.decoder_revision<>p_decoder AND j.state<>'complete'
  AND NOT EXISTS(SELECT 1 FROM shadow_v2.history_receipts r WHERE r.job_id=j.id);
 -- Older migrations may have already set this decoder without retiring jobs.
 -- Always clean those jobs, but preserve mode and cursor on a repeat migration.
 IF c.decoder_revision=p_decoder THEN RETURN; END IF;
 UPDATE shadow_v2.history_control SET decoder_revision=p_decoder,scan_cursor=0,
  mode='disabled',healthy_since=NULL,last_sample_at=NULL WHERE singleton;
END $$;
REVOKE ALL ON FUNCTION shadow_v2.history_set_decoder(text) FROM PUBLIC;
CREATE OR REPLACE FUNCTION shadow_v2.history_discover(p_decoder text,p_limit integer)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE c shadow_v2.history_control; item record; n integer:=0; last_seen bigint;
BEGIN
 IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 32 OR p_decoder IS NULL OR length(p_decoder) NOT BETWEEN 1 AND 128 THEN RAISE EXCEPTION 'invalid history discovery bounds'; END IF;
 SELECT * INTO STRICT c FROM shadow_v2.history_control WHERE singleton FOR UPDATE;
 IF c.mode='disabled' THEN RETURN 0; END IF;
 IF c.decoder_revision<>p_decoder THEN RAISE EXCEPTION 'history decoder differs from approved worker revision'; END IF;
 -- Live/direct repair or a reorg can retire a queued obligation. Reconcile only
 -- a bounded page, without pretending that this certifies overall history.
 UPDATE shadow_v2.history_jobs j SET state='superseded',evidence=NULL,affected=NULL,
  lease_owner=NULL,lease_until=NULL,lease_epoch=j.lease_epoch+1,updated_at=clock_timestamp()
 WHERE j.id IN (SELECT q.id FROM shadow_v2.history_jobs q JOIN public.indexer_deferred_decodes d ON d.sequence=q.obligation_sequence
  WHERE q.state IN ('pending','retry','preparing','prepared','needs_review') AND d.status<>'pending'
  ORDER BY q.id LIMIT 32 FOR UPDATE OF q SKIP LOCKED);

 FOR item IN SELECT d.* FROM public.indexer_deferred_decodes d
 WHERE d.sequence>c.scan_cursor AND d.status='pending' AND d.reason LIKE 'identity_dependency:%'
 ORDER BY d.sequence LIMIT p_limit LOOP
  IF NOT EXISTS(SELECT 1 FROM shadow_v2.history_jobs WHERE obligation_sequence=item.sequence AND decoder_revision=p_decoder)
     AND (SELECT count(*) FROM shadow_v2.history_jobs)>=c.job_limit THEN
   UPDATE shadow_v2.history_control SET last_error='history job capacity reached',heartbeat_at=clock_timestamp();
   RETURN n;
  END IF;
  INSERT INTO shadow_v2.history_jobs(obligation_sequence,decoder_revision,txid,block_hash,attempts,last_error)
  VALUES(item.sequence,p_decoder,item.txid,item.block_hash,
   greatest(item.attempts,coalesce((SELECT attempts FROM shadow_v2.repair_queue WHERE txid=item.txid),0)),
   left(coalesce((SELECT last_error FROM shadow_v2.repair_queue WHERE txid=item.txid),item.last_error),512)) ON CONFLICT DO NOTHING;
  UPDATE shadow_v2.history_jobs SET state='pending',next_attempt_at=clock_timestamp()
  WHERE obligation_sequence=item.sequence AND decoder_revision=p_decoder AND state='superseded'
   AND NOT EXISTS(SELECT 1 FROM shadow_v2.history_receipts r WHERE r.job_id=history_jobs.id);
  UPDATE shadow_v2.history_jobs SET state='needs_review',error_kind='reopened_obligation',
   last_error='previously committed obligation is pending again; retained receipt requires review',updated_at=clock_timestamp()
  WHERE obligation_sequence=item.sequence AND decoder_revision=p_decoder AND state='complete';
  last_seen:=item.sequence;n:=n+1;
 END LOOP;
 UPDATE shadow_v2.history_control SET scan_cursor=coalesce(last_seen,0),decoder_revision=p_decoder,
 heartbeat_at=clock_timestamp(),last_error=NULL WHERE singleton;
 RETURN n;
END $$;
CREATE OR REPLACE FUNCTION shadow_v2.history_claim(p_owner text,p_limit integer)
RETURNS SETOF shadow_v2.history_jobs LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE available integer;
BEGIN
 IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 2 OR p_owner IS NULL OR length(p_owner) NOT BETWEEN 1 AND 128 THEN RAISE EXCEPTION 'invalid history claim bounds'; END IF;
 PERFORM 1 FROM shadow_v2.history_control WHERE singleton FOR UPDATE;
 SELECT greatest(0,2-count(*))::integer INTO available FROM shadow_v2.history_jobs WHERE state='preparing' AND lease_until>clock_timestamp();
 IF available=0 THEN RETURN; END IF;
 IF NOT EXISTS(SELECT 1 FROM shadow_v2.history_control WHERE mode<>'disabled' AND retained_bytes<byte_limit) THEN RETURN; END IF;
 RETURN QUERY UPDATE shadow_v2.history_jobs j SET state='preparing',lease_owner=p_owner,
  lease_epoch=lease_epoch+1,lease_until=clock_timestamp()+interval '60 seconds',attempts=attempts+1,updated_at=clock_timestamp()
 WHERE id IN (SELECT q.id FROM shadow_v2.history_jobs q CROSS JOIN shadow_v2.history_control c
  WHERE q.decoder_revision=c.decoder_revision AND ((q.state IN ('pending','retry') AND q.next_attempt_at<=clock_timestamp()) OR (q.state='preparing' AND q.lease_until<clock_timestamp()))
  ORDER BY q.next_attempt_at,q.id LIMIT least(p_limit,available) FOR UPDATE OF q SKIP LOCKED)
 RETURNING j.*;
END $$;
CREATE OR REPLACE FUNCTION shadow_v2.history_prepared(p_id bigint,p_epoch bigint,p_owner text,p_evidence jsonb,p_affected jsonb,p_source_epoch bigint)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
 PERFORM 1 FROM shadow_v2.history_control WHERE singleton FOR UPDATE;
 IF p_evidence IS NULL OR p_affected IS NULL OR p_source_epoch IS NULL THEN RAISE EXCEPTION 'history proof missing'; END IF;
 UPDATE shadow_v2.history_jobs SET state='prepared',evidence=p_evidence,affected=p_affected,
 evidence_digest=encode(sha256(convert_to(jsonb_build_array(p_evidence,p_affected)::text,'UTF8')),'hex'),source_epoch=p_source_epoch,prepared_at=clock_timestamp(),
 lease_until=NULL,lease_owner=NULL,updated_at=clock_timestamp(),last_error=last_error
 WHERE id=p_id AND lease_epoch=p_epoch AND lease_owner=p_owner AND lease_until>clock_timestamp() AND state='preparing';
 RETURN FOUND;
END $$;
CREATE OR REPLACE FUNCTION shadow_v2.history_failed(p_id bigint,p_epoch bigint,p_owner text,p_kind text,p_error text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE j shadow_v2.history_jobs; failures integer;
BEGIN
 PERFORM 1 FROM shadow_v2.history_control WHERE singleton FOR UPDATE;
 SELECT * INTO j FROM shadow_v2.history_jobs WHERE id=p_id AND lease_epoch=p_epoch AND lease_owner=p_owner AND state='preparing' AND lease_until>clock_timestamp() FOR UPDATE;
 IF NOT FOUND THEN RETURN false; END IF;
 failures:=CASE WHEN j.error_kind=p_kind AND j.last_error=left(p_error,512) THEN j.consecutive_failures+1 ELSE 1 END;
 UPDATE shadow_v2.history_jobs SET
 state=CASE WHEN p_kind IN ('oversized','integrity','unsupported') OR (failures>=3 AND p_kind<>'source_unavailable') THEN 'needs_review' ELSE 'retry' END,
 evidence=NULL,affected=NULL,evidence_digest=NULL,lease_owner=NULL,lease_until=NULL,
 error_kind=left(p_kind,64),last_error=left(p_error,512),consecutive_failures=failures,
 next_attempt_at=clock_timestamp()+make_interval(secs=>least(300,5*power(2,least(j.attempts,6)))::integer),updated_at=clock_timestamp()
 WHERE id=p_id;
 RETURN true;
END $$;
CREATE OR REPLACE FUNCTION shadow_v2.history_status() RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
 SELECT jsonb_build_object('mode',c.mode,'heartbeatAt',c.heartbeat_at,'pauseReason',c.pause_reason,
 'retainedBytes',c.retained_bytes,'byteLimit',c.byte_limit,'lastCommitAt',c.last_commit_at,
 'coverageStatus','incomplete','lastError',c.last_error,
 'states',(SELECT coalesce(jsonb_object_agg(state,n),'{}') FROM (SELECT state,count(*) n FROM shadow_v2.history_jobs GROUP BY state) x),
 'oldestEligibleAgeSeconds',(SELECT coalesce(extract(epoch FROM current_timestamp-min(created_at)),0) FROM shadow_v2.history_jobs WHERE state IN ('pending','prepared','preparing') OR (state='retry' AND next_attempt_at<=current_timestamp)),
 'recentFailures',(SELECT coalesce(jsonb_agg(x),'[]'::jsonb) FROM (SELECT id,state,error_kind AS reason,updated_at AS observed_at FROM shadow_v2.history_jobs WHERE error_kind IS NOT NULL AND state IN ('retry','needs_review') ORDER BY updated_at DESC LIMIT 10) x),
 'committed',(SELECT count(*) FROM shadow_v2.history_receipts)) FROM shadow_v2.history_control c;
$$;
REVOKE ALL ON FUNCTION shadow_v2.history_account(),shadow_v2.history_discover(text,integer),
 shadow_v2.history_claim(text,integer),shadow_v2.history_prepared(bigint,bigint,text,jsonb,jsonb,bigint),
 shadow_v2.history_failed(bigint,bigint,text,text,text),shadow_v2.history_status() FROM PUBLIC;
GRANT USAGE ON SCHEMA public,shadow_v2 TO markets_history_worker;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO markets_history_worker;
GRANT SELECT ON shadow_v2.identity,shadow_v2.guarded_tables,shadow_v2.control,shadow_v2.serving,shadow_v2.steps,shadow_v2.acceptance_events,
 shadow_v2.history_control,shadow_v2.history_jobs,shadow_v2.history_receipts,shadow_v2.repair_queue TO markets_history_worker;
GRANT EXECUTE ON FUNCTION shadow_v2.history_discover(text,integer),shadow_v2.history_claim(text,integer),
 shadow_v2.history_prepared(bigint,bigint,text,jsonb,jsonb,bigint),shadow_v2.history_failed(bigint,bigint,text,text,text),
 shadow_v2.history_status() TO markets_history_worker;

-- Owner-only admission outcomes. Taking control before jobs matches accounting
-- and discovery lock order. A lost commit response must never undo a receipt.
CREATE OR REPLACE FUNCTION shadow_v2.history_admission_failed(p_id bigint,p_kind text,p_error text)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE j shadow_v2.history_jobs; failures integer;
BEGIN
 PERFORM 1 FROM shadow_v2.history_control WHERE singleton FOR UPDATE NOWAIT;
 SELECT * INTO j FROM shadow_v2.history_jobs WHERE id=p_id FOR UPDATE NOWAIT;
 IF NOT FOUND OR j.state<>'prepared' OR EXISTS(SELECT 1 FROM shadow_v2.history_receipts WHERE job_id=p_id) THEN RETURN; END IF;
 failures:=CASE WHEN j.error_kind=p_kind AND j.last_error=left(p_error,512) THEN j.consecutive_failures+1 ELSE 1 END;
 UPDATE shadow_v2.history_jobs SET state=CASE WHEN p_kind IN ('integrity','unsupported','oversized') OR (failures>=3 AND p_kind<>'source_unavailable') THEN 'needs_review' ELSE 'retry' END,
  consecutive_failures=failures,attempts=attempts+1,error_kind=p_kind,last_error=left(p_error,512),
  evidence=NULL,affected=NULL,evidence_digest=NULL,next_attempt_at=clock_timestamp()+interval '30 seconds',updated_at=clock_timestamp()
 WHERE id=p_id;
END $$;
CREATE OR REPLACE FUNCTION shadow_v2.history_retry(p_id bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 PERFORM 1 FROM shadow_v2.history_control WHERE singleton FOR UPDATE NOWAIT;
 UPDATE shadow_v2.history_jobs SET state='pending',evidence=NULL,affected=NULL,evidence_digest=NULL,
  next_attempt_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL,lease_epoch=lease_epoch+1,
  consecutive_failures=0,updated_at=clock_timestamp()
 WHERE id=p_id AND state IN ('needs_review','retry') AND NOT EXISTS(SELECT 1 FROM shadow_v2.history_receipts WHERE job_id=p_id);
 RETURN FOUND;
END $$;
CREATE OR REPLACE FUNCTION shadow_v2.history_sample() RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE source_age bigint; serving_age bigint; p95 double precision; good boolean; n integer;
BEGIN
 PERFORM 1 FROM shadow_v2.history_control WHERE singleton FOR UPDATE NOWAIT;
 IF EXISTS(SELECT 1 FROM shadow_v2.history_control WHERE last_sample_at>clock_timestamp()-interval '1 second') THEN RETURN; END IF;
 UPDATE shadow_v2.history_control SET healthy_since=NULL WHERE last_sample_at<clock_timestamp()-interval '5 seconds';
 SELECT (extract(epoch FROM clock_timestamp())*1000)::bigint-b.timestamp_ms,
   CASE WHEN s.ready AND NOT s.invalidation_pending THEN (extract(epoch FROM clock_timestamp())*1000)::bigint-s.checkpoint_ms END
 INTO source_age,serving_age FROM shadow_v2.control c CROSS JOIN shadow_v2.serving s LEFT JOIN public.blocks b ON b.hash=c.checkpoint_hash
 WHERE c.active_plan IS NULL AND c.source_checked_at>=clock_timestamp()-interval '5 seconds';
 DELETE FROM shadow_v2.history_pressure WHERE observed_at<clock_timestamp()-interval '5 minutes';
 INSERT INTO shadow_v2.history_pressure(source_lag_ms,serving_lag_ms,healthy)
 VALUES(source_age,serving_age,coalesce(source_age BETWEEN 0 AND 5000 AND serving_age BETWEEN 0 AND 2000,false));
 SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY serving_lag_ms),count(*) INTO p95,n
 FROM shadow_v2.history_pressure WHERE observed_at>=clock_timestamp()-interval '60 seconds';
 good:=coalesce(source_age BETWEEN 0 AND 5000 AND serving_age BETWEEN 0 AND 2000 AND p95<=2000 AND n>=2,false);
 UPDATE shadow_v2.history_control SET last_sample_at=clock_timestamp(),
  pause_reason=CASE WHEN EXISTS(SELECT 1 FROM shadow_v2.control WHERE active_plan IS NOT NULL) THEN 'canonical_busy' WHEN EXISTS(SELECT 1 FROM shadow_v2.tx_sync_requests WHERE expires_at>clock_timestamp()) THEN 'direct_sync_pending' ELSE NULL END,
  healthy_since=CASE WHEN good THEN coalesce(healthy_since,clock_timestamp()) END;
END $$;
REVOKE ALL ON FUNCTION shadow_v2.history_admission_failed(bigint,text,text),shadow_v2.history_retry(bigint),shadow_v2.history_sample() FROM PUBLIC;

GRANT USAGE ON SCHEMA shadow_v2 TO markets_history_observer;
GRANT EXECUTE ON FUNCTION shadow_v2.history_status() TO markets_history_observer;

CREATE OR REPLACE FUNCTION shadow_v2.history_receipt_immutable() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN RAISE EXCEPTION 'historical commit receipts are immutable'; END $$;
REVOKE ALL ON FUNCTION shadow_v2.history_receipt_immutable() FROM PUBLIC;
DROP TRIGGER IF EXISTS history_receipt_guard ON shadow_v2.history_receipts;
CREATE TRIGGER history_receipt_guard BEFORE UPDATE OR DELETE OR TRUNCATE ON shadow_v2.history_receipts
FOR EACH STATEMENT EXECUTE FUNCTION shadow_v2.history_receipt_immutable();
