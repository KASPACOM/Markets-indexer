-- Durable history metadata has no lifetime job-count ceiling. Existing evidence
-- byte limits, two preparation leases, source proofs and canonical fences remain.
CREATE INDEX IF NOT EXISTS history_active_capacity ON shadow_v2.history_jobs(state,lease_until)
 WHERE state IN ('preparing','prepared');
COMMENT ON COLUMN shadow_v2.history_control.job_limit IS
 'Maximum prepared jobs plus unexpired preparation leases; durable backlog and receipts do not consume execution slots';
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
DECLARE available integer; work_available integer;
BEGIN
 IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 2 OR p_owner IS NULL OR length(p_owner) NOT BETWEEN 1 AND 128 THEN RAISE EXCEPTION 'invalid history claim bounds'; END IF;
 PERFORM 1 FROM shadow_v2.history_control WHERE singleton FOR UPDATE;
 SELECT greatest(0,2-count(*))::integer INTO available FROM shadow_v2.history_jobs WHERE state='preparing' AND lease_until>clock_timestamp();
 -- Retried, missing, reviewed and completed jobs are durable backlog, not active work.
 SELECT greatest(0,c.job_limit-(SELECT count(*) FROM shadow_v2.history_jobs
  WHERE state='prepared' OR (state='preparing' AND lease_until>clock_timestamp())))::integer
 INTO work_available FROM shadow_v2.history_control c;
 available:=least(available,work_available);
 IF available=0 THEN RETURN; END IF;
 IF NOT EXISTS(SELECT 1 FROM shadow_v2.history_control WHERE mode<>'disabled' AND retained_bytes<byte_limit) THEN RETURN; END IF;
 RETURN QUERY UPDATE shadow_v2.history_jobs j SET state='preparing',lease_owner=p_owner,
  lease_epoch=lease_epoch+1,lease_until=clock_timestamp()+interval '60 seconds',attempts=attempts+1,updated_at=clock_timestamp()
 WHERE id IN (SELECT q.id FROM shadow_v2.history_jobs q JOIN public.indexer_deferred_decodes d ON d.sequence=q.obligation_sequence CROSS JOIN shadow_v2.history_control c
  WHERE q.decoder_revision=c.decoder_revision AND ((q.state IN ('pending','retry') AND q.next_attempt_at<=clock_timestamp()) OR (q.state='preparing' AND q.lease_until<clock_timestamp()))
  -- This is a necessary readiness check already enforced by the decoder.
  -- Leave blocked children untouched so their oldest pending family member
  -- can prepare first. Unknown families still use the full preparation checks.
  AND NOT EXISTS (SELECT 1 FROM public.indexer_deferred_decodes p
   WHERE p.status='pending' AND p.sequence<d.sequence
    AND p.covenant_ids && d.covenant_ids)
  ORDER BY q.next_attempt_at,q.id LIMIT least(p_limit,available) FOR UPDATE OF q SKIP LOCKED)
 RETURNING j.*;
END $$;

CREATE OR REPLACE FUNCTION shadow_v2.history_status() RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
 SELECT jsonb_build_object('mode',c.mode,'heartbeatAt',c.heartbeat_at,'pauseReason',c.pause_reason,
 'retainedBytes',c.retained_bytes,'byteLimit',c.byte_limit,'lastCommitAt',c.last_commit_at,
 'coverageStatus','incomplete','lastError',c.last_error,
 'workLimit',c.job_limit,
 'activeWork',(SELECT count(*) FROM shadow_v2.history_jobs WHERE state='prepared' OR (state='preparing' AND lease_until>current_timestamp)),
 'states',(SELECT coalesce(jsonb_object_agg(state,n),'{}') FROM (SELECT state,count(*) n FROM shadow_v2.history_jobs GROUP BY state) x),
 'oldestEligibleAgeSeconds',(SELECT coalesce(extract(epoch FROM current_timestamp-min(created_at)),0) FROM shadow_v2.history_jobs WHERE state IN ('pending','prepared','preparing') OR (state='retry' AND next_attempt_at<=current_timestamp)),
 'recentFailures',(SELECT coalesce(jsonb_agg(x),'[]'::jsonb) FROM (SELECT id,state,error_kind AS reason,updated_at AS observed_at FROM shadow_v2.history_jobs WHERE error_kind IS NOT NULL AND state IN ('retry','needs_review') ORDER BY updated_at DESC LIMIT 10) x),
 'committed',(SELECT count(*) FROM shadow_v2.history_receipts)) FROM shadow_v2.history_control c;
$$;
