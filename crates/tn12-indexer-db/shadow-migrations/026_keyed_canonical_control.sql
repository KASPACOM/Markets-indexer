-- Key the enforced singleton; preserve ownership, undo and publication semantics.

CREATE OR REPLACE FUNCTION shadow_v2.acquire(p_owner text, p_lease_seconds integer DEFAULT 30)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE c shadow_v2.control;
BEGIN
    IF p_owner IS NULL OR length(p_owner) = 0 OR p_lease_seconds NOT BETWEEN 1 AND 300 THEN
        RAISE EXCEPTION 'invalid ownership parameters';
    END IF;
    SELECT * INTO STRICT c FROM shadow_v2.control WHERE singleton FOR UPDATE;
    IF c.owner_id IS NOT NULL AND c.heartbeat_at >= clock_timestamp() - make_interval(secs => p_lease_seconds) THEN
        RAISE EXCEPTION 'ownership held' USING ERRCODE = '55000';
    END IF;
    -- Preserve unfinished AND sealed plans, including their exact cursor.
    UPDATE shadow_v2.control SET epoch = epoch + 1, owner_id = p_owner,
        heartbeat_at = clock_timestamp() WHERE singleton RETURNING epoch INTO c.epoch;
    RETURN c.epoch;
END $$;

CREATE OR REPLACE FUNCTION shadow_v2.consumer_done(p_epoch bigint, p_plan bigint, p_consumer text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE p shadow_v2.plans; v_revision bigint;
BEGIN
    p := shadow_v2.fence(p_epoch,p_plan);
    IF p.cursor <> p.step_count OR p_consumer IS NULL OR NOT (p_consumer = ANY(p.required_consumers)) THEN
        RAISE EXCEPTION 'consumer or cursor mismatch';
    END IF;
    SELECT revision INTO v_revision FROM shadow_v2.control WHERE singleton;
    INSERT INTO shadow_v2.consumers(plan_id,consumer,cursor,target_hash,revision,epoch)
        VALUES(p_plan,p_consumer,p.cursor,p.target_hash,v_revision,p_epoch)
        ON CONFLICT(plan_id,consumer) DO UPDATE SET cursor=excluded.cursor,
        target_hash=excluded.target_hash,revision=excluded.revision,epoch=excluded.epoch;
END $$;

CREATE OR REPLACE FUNCTION shadow_v2.begin_canonical(p_epoch bigint,p_base bytea,p_target bytea,
    p_score bigint,p_steps jsonb,p_source_epoch bigint DEFAULT NULL) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE c shadow_v2.control; v_plan bigint; v_bytes bigint;
BEGIN
    SELECT * INTO STRICT c FROM shadow_v2.control WHERE singleton FOR UPDATE;
    IF p_epoch IS NULL OR c.epoch<>p_epoch OR c.owner_id IS NULL THEN
        RAISE EXCEPTION 'stale owner' USING ERRCODE='55000';
    END IF;
    IF c.active_plan IS NOT NULL THEN RAISE EXCEPTION 'unfinished plan must be resumed'; END IF;
    IF c.checkpoint_hash IS DISTINCT FROM p_base THEN RAISE EXCEPTION 'base checkpoint mismatch'; END IF;
    IF p_steps IS NULL OR jsonb_typeof(p_steps)<>'array' THEN RAISE EXCEPTION 'steps must be an array'; END IF;
    IF EXISTS(SELECT 1 FROM jsonb_array_elements(p_steps) s WHERE s->>'kind'='remove') THEN
        -- API requests hold the shared form through response construction.
        -- Invalidate before any reversal, even if a process dies after begin.
        PERFORM pg_advisory_xact_lock(73421001);
        UPDATE shadow_v2.serving SET ready=false,invalidation_pending=true,
            reorg_epoch=reorg_epoch+CASE WHEN p_source_epoch IS NULL THEN 1 ELSE 0 END;
    END IF;
    IF p_source_epoch IS NULL THEN SELECT reorg_epoch INTO p_source_epoch FROM shadow_v2.serving; END IF;
    IF p_source_epoch > (SELECT reorg_epoch FROM shadow_v2.serving) THEN RAISE EXCEPTION 'future source observation epoch'; END IF;
    v_bytes:=octet_length(p_steps::text);
    INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes,source_epoch)
        VALUES(p_base,p_target,p_score,ARRAY['ingestor'],jsonb_array_length(p_steps),v_bytes,p_source_epoch) RETURNING id INTO v_plan;
    INSERT INTO shadow_v2.steps(plan_id,ordinal,kind,evidence)
        SELECT v_plan,ord-1,item->>'kind',item->'evidence'
        FROM jsonb_array_elements(p_steps) WITH ORDINALITY AS s(item,ord);
    UPDATE shadow_v2.control SET active_plan=v_plan,ready=false,heartbeat_at=clock_timestamp(),retained_bytes=retained_bytes+v_bytes WHERE singleton;
    INSERT INTO shadow_v2.journal(plan_id,epoch,revision,cursor,phase) VALUES(v_plan,p_epoch,c.revision,0,'begin');
    RETURN v_plan;
END $$;

CREATE OR REPLACE FUNCTION shadow_v2.complete_canonical(p_epoch bigint,p_plan bigint,p_revision bigint)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE p shadow_v2.plans; c shadow_v2.control; v_sequence bigint;
BEGIN
    p:=shadow_v2.fence(p_epoch,p_plan);
    SELECT * INTO STRICT c FROM shadow_v2.control WHERE singleton;
    IF p_revision IS NULL OR p_revision<>c.revision OR p.cursor<>p.step_count THEN
        RAISE EXCEPTION 'verification revision or cursor mismatch';
    END IF;
    IF NOT c.source_validated THEN RAISE EXCEPTION 'seed requires live source validation'; END IF;
    IF p.required_consumers<>ARRAY['ingestor'] OR NOT EXISTS(
        SELECT 1 FROM shadow_v2.consumers WHERE plan_id=p_plan AND consumer='ingestor'
        AND cursor=p.cursor AND target_hash=p.target_hash AND revision=p_revision AND epoch=p_epoch) THEN
        RAISE EXCEPTION 'canonical consumer missing or stale';
    END IF;
    -- Sealing, checkpoint advancement and durable change boundary are one commit.
    UPDATE shadow_v2.plans SET status='sealed',sealed_revision=p_revision,published_epoch=p_epoch WHERE id=p_plan;
    UPDATE shadow_v2.plans SET status='completed' WHERE id=p_plan;
    UPDATE shadow_v2.control SET completed_plan=p_plan,active_plan=NULL,owner_id=NULL,heartbeat_at=NULL,
        ready=false,checkpoint_hash=p.target_hash,checkpoint_score=p.target_score WHERE singleton;
    INSERT INTO shadow_v2.completions(plan_id,base_hash,target_hash,target_score,revision,
        decoder_revision,undo_end,reorg_epoch,metadata)
    SELECT p_plan,p.base_hash,p.target_hash,p.target_score,p_revision,
        c.seed_manifest->>'decoder_revision',coalesce((SELECT max(id) FROM shadow_v2.undo WHERE plan_id=p_plan),0),
        p.source_epoch,to_jsonb(control)
    FROM shadow_v2.serving s CROSS JOIN shadow_v2.control control WHERE control.singleton
    RETURNING sequence INTO v_sequence;
    UPDATE shadow_v2.serving SET invalidation_pending=false WHERE reorg_epoch=p.source_epoch;
    UPDATE shadow_v2.repair_queue SET state='complete',updated_at=clock_timestamp() WHERE plan_id=p_plan AND state='admitted';
    INSERT INTO shadow_v2.journal(plan_id,epoch,revision,cursor,phase)
        VALUES(p_plan,p_epoch,p_revision,p.cursor,'canonical_complete');
    RETURN v_sequence;
END $$;
