-- Probe position is scheduling state, never a coverage or verification cursor.
ALTER TABLE shadow_v2.history_control ADD COLUMN IF NOT EXISTS probe_after bigint NOT NULL DEFAULT 0;
ALTER TABLE shadow_v2.history_control ADD COLUMN IF NOT EXISTS probe_end bigint NOT NULL DEFAULT 0;
ALTER TABLE shadow_v2.history_control ADD COLUMN IF NOT EXISTS probe_turn boolean NOT NULL DEFAULT false;
CREATE OR REPLACE FUNCTION shadow_v2.history_claim(p_owner text,p_limit integer)
RETURNS SETOF shadow_v2.history_jobs LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE available integer; work_available integer; after_id bigint; end_id bigint; scoped_first boolean;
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
 SELECT probe_after,probe_end,probe_turn INTO after_id,end_id,scoped_first FROM shadow_v2.history_control;
 -- Freeze a generation boundary so newly discovered jobs cannot prevent wrap.
 IF end_id=0 THEN
  after_id:=0;
  SELECT coalesce(max(id),0) INTO end_id FROM shadow_v2.history_jobs;
 END IF;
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
 ), probe AS MATERIALIZED (
  SELECT c.id,c.sequence FROM candidates c WHERE c.id>after_id AND c.id<=end_id ORDER BY c.id LIMIT 64
 ), scoped AS MATERIALIZED (
  -- This is a lease hint only. Rust verifies every input and output and repeats
  -- the proof under canonical ownership before allowing any mutation.
  SELECT p.id FROM probe p JOIN public.indexer_deferred_decodes d ON d.sequence=p.sequence
  WHERE EXISTS(SELECT 1 FROM blocked b WHERE b.id=p.id)
    AND jsonb_typeof(d.raw_transaction->'inputs')='array'
    AND jsonb_array_length(CASE WHEN jsonb_typeof(d.raw_transaction->'inputs')='array' THEN d.raw_transaction->'inputs' ELSE '[]'::jsonb END) BETWEEN 1 AND 256
    AND NOT EXISTS (
      SELECT 1 FROM jsonb_array_elements(CASE WHEN jsonb_typeof(d.raw_transaction->'inputs')='array' THEN d.raw_transaction->'inputs' ELSE '[]'::jsonb END) i
      WHERE NOT EXISTS(SELECT 1 FROM public.covenant_utxos u
       WHERE u.txid=CASE WHEN i->>'previous_outpoint_hash' ~ '^[0-9a-fA-F]{64}$' THEN decode(i->>'previous_outpoint_hash','hex') END
         AND u.vout=CASE WHEN i->>'previous_outpoint_index' ~ '^[0-9]{1,10}$' THEN (i->>'previous_outpoint_index')::bigint END))
  ORDER BY p.id LIMIT 1
 ), advance AS (
  UPDATE shadow_v2.history_control SET probe_after=coalesce((SELECT max(id) FROM probe),0),
   probe_end=CASE WHEN EXISTS(SELECT 1 FROM probe) THEN end_id ELSE 0 END,probe_turn=NOT probe_turn
  WHERE singleton RETURNING singleton
 ), selected AS (
  SELECT q.id FROM candidates c JOIN shadow_v2.history_jobs q ON q.id=c.id
  CROSS JOIN advance
  WHERE NOT EXISTS(SELECT 1 FROM blocked b WHERE b.id=c.id) OR EXISTS(SELECT 1 FROM scoped s WHERE s.id=c.id)
  -- Reserve one of two slots for a scoped probe. Single-slot callers alternate.
  ORDER BY CASE WHEN EXISTS(SELECT 1 FROM scoped s WHERE s.id=c.id) THEN CASE WHEN least(p_limit,available)>1 OR scoped_first THEN 0 ELSE 2 END ELSE 1 END,
   c.next_attempt_at,c.id LIMIT least(p_limit,available) FOR UPDATE OF q SKIP LOCKED
 )
 UPDATE shadow_v2.history_jobs j SET state='preparing',lease_owner=p_owner,
  lease_epoch=lease_epoch+1,lease_until=clock_timestamp()+interval '60 seconds',attempts=attempts+1,updated_at=clock_timestamp()
 WHERE id IN (SELECT id FROM selected) RETURNING j.*;
END $$;
