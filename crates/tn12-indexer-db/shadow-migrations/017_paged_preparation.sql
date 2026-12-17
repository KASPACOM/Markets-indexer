-- Paged admission already limits each evidence row and all retained evidence.
-- Aggregate per-plan ceilings must not reject a fully staged valid block.
-- No data is deleted. Run before deploying the paged-preparation writer.
ALTER TABLE shadow_v2.plans
    DROP CONSTRAINT plans_step_count_check,
    DROP CONSTRAINT plans_evidence_bytes_check,
    ADD CONSTRAINT plans_step_count_check CHECK(step_count >= 0) NOT VALID,
    ADD CONSTRAINT plans_evidence_bytes_check CHECK(evidence_bytes >= 0) NOT VALID;
ALTER TABLE shadow_v2.plans VALIDATE CONSTRAINT plans_step_count_check;
ALTER TABLE shadow_v2.plans VALIDATE CONSTRAINT plans_evidence_bytes_check;

-- Header identity, total count and evidence charge are fixed before any step is
-- applied. All pages are inserted by the trusted writer in this same transaction.
CREATE OR REPLACE FUNCTION shadow_v2.begin_paged(
    p_epoch bigint,p_base bytea,p_target bytea,p_score bigint,p_prefix jsonb,
    p_count bigint,p_bytes bigint,p_source_epoch bigint,p_split boolean)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE c shadow_v2.control; v_plan bigint;
BEGIN
    SELECT * INTO STRICT c FROM shadow_v2.control WHERE singleton FOR UPDATE;
    IF p_epoch IS NULL OR c.epoch<>p_epoch OR c.owner_id IS NULL THEN
        RAISE EXCEPTION 'stale owner' USING ERRCODE='55000';
    END IF;
    IF c.active_plan IS NOT NULL THEN RAISE EXCEPTION 'unfinished plan must be resumed'; END IF;
    IF c.checkpoint_hash IS DISTINCT FROM p_base THEN RAISE EXCEPTION 'base checkpoint mismatch'; END IF;
    IF p_prefix IS NULL OR jsonb_typeof(p_prefix)<>'array' OR p_count IS NULL OR p_bytes IS NULL
        OR p_count<jsonb_array_length(p_prefix) OR p_bytes<octet_length(p_prefix::text) OR p_split IS NULL THEN
        RAISE EXCEPTION 'invalid paged plan metadata';
    END IF;
    IF (SELECT format_version FROM shadow_v2.identity) IS DISTINCT FROM (CASE WHEN p_split THEN 2 ELSE 1 END) THEN
        RAISE EXCEPTION 'paged plan format mismatch';
    END IF;
    IF p_split THEN
        IF EXISTS(SELECT 1 FROM jsonb_array_elements(p_prefix) s WHERE s->>'kind'='remove') THEN
            PERFORM pg_advisory_xact_lock(73421001);
            UPDATE shadow_v2.serving SET ready=false,invalidation_pending=true,
                reorg_epoch=reorg_epoch+CASE WHEN p_source_epoch IS NULL THEN 1 ELSE 0 END;
        END IF;
        IF p_source_epoch IS NULL THEN SELECT reorg_epoch INTO p_source_epoch FROM shadow_v2.serving; END IF;
        IF p_source_epoch > (SELECT reorg_epoch FROM shadow_v2.serving) THEN RAISE EXCEPTION 'future source observation epoch'; END IF;
        INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes,source_epoch)
            VALUES(p_base,p_target,p_score,ARRAY['ingestor'],p_count,p_bytes,p_source_epoch) RETURNING id INTO v_plan;
    ELSE
        INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes)
            VALUES(p_base,p_target,p_score,ARRAY['ingestor','projection'],p_count,p_bytes) RETURNING id INTO v_plan;
    END IF;
    INSERT INTO shadow_v2.steps(plan_id,ordinal,kind,evidence)
        SELECT v_plan,ord-1,item->>'kind',item->'evidence' FROM jsonb_array_elements(p_prefix) WITH ORDINALITY AS s(item,ord);
    UPDATE shadow_v2.control SET active_plan=v_plan,ready=false,heartbeat_at=clock_timestamp(),retained_bytes=retained_bytes+p_bytes WHERE singleton;
    INSERT INTO shadow_v2.journal(plan_id,epoch,revision,cursor,phase) VALUES(v_plan,p_epoch,c.revision,0,'begin');
    RETURN v_plan;
END $$;
REVOKE ALL ON FUNCTION shadow_v2.begin_paged(bigint,bytea,bytea,bigint,jsonb,bigint,bigint,bigint,boolean) FROM PUBLIC;
