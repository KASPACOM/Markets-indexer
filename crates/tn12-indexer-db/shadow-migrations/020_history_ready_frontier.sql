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
 -- Compute each family's first obligation once instead of probing the pending
 -- GIN index once per queued child. Preserve the existing readiness semantics.
 RETURN QUERY WITH heads AS MATERIALIZED (
  SELECT family,min(sequence) AS first_sequence
  FROM public.indexer_deferred_decodes p CROSS JOIN LATERAL unnest(p.covenant_ids) family
  WHERE p.status='pending' GROUP BY family
 ), candidates AS MATERIALIZED (
  SELECT q.id,q.next_attempt_at,d.sequence,d.covenant_ids
  FROM shadow_v2.history_jobs q JOIN public.indexer_deferred_decodes d ON d.sequence=q.obligation_sequence
  CROSS JOIN shadow_v2.history_control c
  WHERE d.status='pending' AND q.decoder_revision=c.decoder_revision AND ((q.state IN ('pending','retry') AND q.next_attempt_at<=clock_timestamp()) OR (q.state='preparing' AND q.lease_until<clock_timestamp()))
 ), blocked AS MATERIALIZED (
  SELECT DISTINCT c.id FROM candidates c CROSS JOIN LATERAL unnest(c.covenant_ids) family
  JOIN heads h USING(family) WHERE h.first_sequence<c.sequence
 ), selected AS (
  SELECT q.id FROM candidates c JOIN shadow_v2.history_jobs q ON q.id=c.id
  WHERE NOT EXISTS(SELECT 1 FROM blocked b WHERE b.id=c.id)
  ORDER BY c.next_attempt_at,c.id LIMIT least(p_limit,available) FOR UPDATE OF q SKIP LOCKED
 )
 UPDATE shadow_v2.history_jobs j SET state='preparing',lease_owner=p_owner,
  lease_epoch=lease_epoch+1,lease_until=clock_timestamp()+interval '60 seconds',attempts=attempts+1,updated_at=clock_timestamp()
 WHERE id IN (SELECT id FROM selected) RETURNING j.*;
END $$;
