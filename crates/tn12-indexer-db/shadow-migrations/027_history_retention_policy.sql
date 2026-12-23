-- Seven-day active retry policy. This is scheduling, never proof of pruning or completion.
CREATE OR REPLACE FUNCTION shadow_v2.history_failed(p_id bigint,p_epoch bigint,p_owner text,p_kind text,p_error text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE j shadow_v2.history_jobs; failures integer; kind text:=p_kind; old_kind text; delay integer;
 absence constant text:='retained evidence or preceding dependency unavailable; coverage remains incomplete';
BEGIN
 PERFORM 1 FROM shadow_v2.history_control WHERE singleton FOR UPDATE;
 SELECT * INTO j FROM shadow_v2.history_jobs WHERE id=p_id AND lease_epoch=p_epoch AND lease_owner=p_owner AND state='preparing' AND lease_until>clock_timestamp() FOR UPDATE;
 IF NOT FOUND THEN RETURN false; END IF;
 -- Legacy empty preparation results are ambiguous and must remain retryable.
 -- Network errors retain their existing short retry policy.
 IF p_kind='source_unavailable' AND p_error=absence THEN kind:='evidence_pending'; END IF;
 -- Only a real parent lookup reporting absence may trigger retention policy.
 -- Empty preparation can mean scheduling yield or missing canonical maturity.
 IF kind='source_missing' AND EXISTS (
  SELECT 1 FROM public.blocks b
  JOIN public.indexer_deferred_decodes d ON d.sequence=j.obligation_sequence
  CROSS JOIN shadow_v2.control c
  WHERE b.hash=j.block_hash AND d.status='pending'
   AND d.blue_score<=c.checkpoint_score-1000
   AND b.timestamp_ms>0
   AND b.timestamp_ms<(extract(epoch FROM clock_timestamp()-interval '7 days')*1000)::bigint
 ) THEN kind:='outside_retention'; END IF;
 old_kind:=CASE WHEN j.error_kind='source_unavailable' AND j.last_error=absence THEN 'evidence_pending' ELSE j.error_kind END;
 failures:=CASE WHEN old_kind=kind AND j.last_error=left(p_error,512) THEN j.consecutive_failures+1 ELSE 1 END;
 delay:=CASE WHEN kind='evidence_pending' AND failures>=12 THEN 3600
             WHEN kind='evidence_pending' AND failures>=3 THEN 900
             ELSE least(300,5*power(2,least(j.attempts,6)))::integer END;
 UPDATE shadow_v2.history_jobs SET
 state=CASE WHEN kind IN ('oversized','integrity','unsupported','outside_retention') OR (failures>=3 AND kind NOT IN ('source_unavailable','source_missing','evidence_pending')) THEN 'needs_review' ELSE 'retry' END,
 evidence=NULL,affected=NULL,evidence_digest=NULL,lease_owner=NULL,lease_until=NULL,
 error_kind=left(kind,64),last_error=left(p_error,512),consecutive_failures=failures,
 next_attempt_at=clock_timestamp()+make_interval(secs=>delay),updated_at=clock_timestamp()
 WHERE id=p_id;
 RETURN true;
END $$;
