ALTER TABLE shadow_v2.history_jobs ADD COLUMN IF NOT EXISTS parent_scan_offset integer NOT NULL DEFAULT 0 CHECK(parent_scan_offset BETWEEN 0 AND 256);
-- Candidate bodies authenticate prevouts only. They are never acceptance receipts.
CREATE TABLE IF NOT EXISTS shadow_v2.history_parent_bodies (
 txid bytea PRIMARY KEY CHECK(octet_length(txid)=32),
 body jsonb NOT NULL CHECK(octet_length(body::text)<=1048576),
 body_bytes integer GENERATED ALWAYS AS (octet_length(body::text)) STORED,
 source text NOT NULL CHECK(length(source) BETWEEN 1 AND 2048),
 collected_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE shadow_v2.history_parent_bodies ADD COLUMN IF NOT EXISTS body_bytes integer GENERATED ALWAYS AS (octet_length(body::text)) STORED;
REVOKE ALL ON shadow_v2.history_parent_bodies FROM PUBLIC;
GRANT SELECT ON shadow_v2.history_parent_bodies TO markets_history_worker;
CREATE OR REPLACE FUNCTION shadow_v2.history_store_parent(p_job bigint,p_epoch bigint,p_owner text,p_txid bytea,p_body jsonb,p_source text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE j shadow_v2.history_jobs; existing jsonb;
BEGIN
 -- Serialize capacity accounting; this lock is independent of canonical writes.
 PERFORM pg_advisory_xact_lock(73421018);
 SELECT * INTO j FROM shadow_v2.history_jobs WHERE id=p_job AND lease_epoch=p_epoch AND lease_owner=p_owner AND state='preparing' AND lease_until>clock_timestamp() FOR UPDATE;
 IF NOT FOUND THEN RETURN false; END IF;
 IF NOT EXISTS(SELECT 1 FROM public.indexer_deferred_decodes d, jsonb_array_elements(d.raw_transaction->'inputs') i WHERE d.sequence=j.obligation_sequence AND d.status='pending' AND lower(i->>'previous_outpoint_hash')=encode(p_txid,'hex')) THEN RAISE EXCEPTION 'history parent is not referenced by the retained child'; END IF;
 IF lower(p_body->>'transaction_id') IS DISTINCT FROM encode(p_txid,'hex') THEN RAISE EXCEPTION 'history parent identity mismatch'; END IF;
 SELECT body INTO existing FROM shadow_v2.history_parent_bodies WHERE txid=p_txid;
 IF FOUND THEN RETURN existing=p_body; END IF;
 IF (SELECT count(*) FROM shadow_v2.history_parent_bodies)>=4096 OR
 (SELECT coalesce(sum(body_bytes),0) FROM shadow_v2.history_parent_bodies)+octet_length(p_body::text)>268435456 THEN RAISE EXCEPTION 'history parent evidence capacity reached'; END IF;
 INSERT INTO shadow_v2.history_parent_bodies(txid,body,source) VALUES(p_txid,p_body,p_source);
 RETURN true;
END $$;
REVOKE ALL ON FUNCTION shadow_v2.history_store_parent(bigint,bigint,text,bytea,jsonb,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION shadow_v2.history_store_parent(bigint,bigint,text,bytea,jsonb,text) TO markets_history_worker;

CREATE OR REPLACE FUNCTION shadow_v2.history_parent_cursor(p_job bigint,p_epoch bigint,p_owner text,p_offset integer)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
 UPDATE shadow_v2.history_jobs SET parent_scan_offset=p_offset
 WHERE id=p_job AND lease_epoch=p_epoch AND lease_owner=p_owner AND state='preparing' AND lease_until>clock_timestamp();
 RETURN FOUND;
END $$;
REVOKE ALL ON FUNCTION shadow_v2.history_parent_cursor(bigint,bigint,text,integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION shadow_v2.history_parent_cursor(bigint,bigint,text,integer) TO markets_history_worker;
-- Yield a partially scanned input page without treating it as missing evidence.
CREATE OR REPLACE FUNCTION shadow_v2.history_parent_continue(p_job bigint,p_epoch bigint,p_owner text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
 UPDATE shadow_v2.history_jobs SET state='pending',lease_owner=NULL,lease_until=NULL,
 next_attempt_at=clock_timestamp()+interval '500 milliseconds',updated_at=clock_timestamp(),
 last_error='parent collection continues from durable input cursor'
 WHERE id=p_job AND lease_epoch=p_epoch AND lease_owner=p_owner AND state='preparing'
 AND lease_until>clock_timestamp() AND parent_scan_offset>0;
 RETURN FOUND;
END $$;
REVOKE ALL ON FUNCTION shadow_v2.history_parent_continue(bigint,bigint,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION shadow_v2.history_parent_continue(bigint,bigint,text) TO markets_history_worker;
