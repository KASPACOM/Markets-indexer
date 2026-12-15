-- Only changes scheduling. Canonical mutation, source proof, retry dates,
-- ownership and the two-lease bound remain enforced by the existing paths.
-- CREATE OR REPLACE preserves the restricted worker's existing function grant.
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
