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
 -- Compute the pending family frontier once, instead of a large GIN bitmap
 -- per queued child. This is the same earlier-pending-family exclusion.
 RETURN QUERY WITH family_frontier AS MATERIALIZED (
  SELECT f.family,min(d.sequence) AS first_sequence
  FROM public.indexer_deferred_decodes d CROSS JOIN LATERAL unnest(d.covenant_ids) f(family)
  WHERE d.status='pending' GROUP BY f.family
 ), blocked AS MATERIALIZED (
  SELECT DISTINCT d.sequence
  FROM public.indexer_deferred_decodes d CROSS JOIN LATERAL unnest(d.covenant_ids) f(family)
  JOIN family_frontier first ON first.family=f.family AND first.first_sequence<d.sequence
  WHERE d.status='pending'
 ) UPDATE shadow_v2.history_jobs j SET state='preparing',lease_owner=p_owner,
  lease_epoch=lease_epoch+1,lease_until=clock_timestamp()+interval '60 seconds',attempts=attempts+1,updated_at=clock_timestamp()
 WHERE id IN (SELECT q.id FROM shadow_v2.history_jobs q JOIN public.indexer_deferred_decodes d ON d.sequence=q.obligation_sequence CROSS JOIN shadow_v2.history_control c
  WHERE q.decoder_revision=c.decoder_revision AND ((q.state IN ('pending','retry') AND q.next_attempt_at<=clock_timestamp()) OR (q.state='preparing' AND q.lease_until<clock_timestamp()))
  -- This is a necessary readiness check already enforced by the decoder.
  -- Leave blocked children untouched so their oldest pending family member
  -- can prepare first. Unknown families still use the full preparation checks.
  AND d.status='pending'
  AND NOT EXISTS (SELECT 1 FROM blocked b WHERE b.sequence=d.sequence)
  ORDER BY q.next_attempt_at,q.id LIMIT least(p_limit,available) FOR UPDATE OF q SKIP LOCKED)
 RETURNING j.*;
END $$;

