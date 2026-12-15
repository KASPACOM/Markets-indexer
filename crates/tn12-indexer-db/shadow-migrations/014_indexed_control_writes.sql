-- Preserve undo and cursor semantics; address the enforced singleton by its key.
CREATE OR REPLACE FUNCTION shadow_v2.guard_write() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p shadow_v2.plans; v_epoch bigint; v_plan bigint; v_bytes bigint;
BEGIN
    v_epoch := nullif(current_setting('shadow_v2.epoch',true),'')::bigint;
    v_plan := nullif(current_setting('shadow_v2.plan',true),'')::bigint;
    p := shadow_v2.fence(v_epoch,v_plan);
    v_bytes := COALESCE(octet_length(to_jsonb(OLD)::text),0) + COALESCE(octet_length(to_jsonb(NEW)::text),0) + 256;
    IF v_bytes > 8388608 THEN RAISE EXCEPTION 'shadow undo row exceeds byte budget'; END IF;
    UPDATE shadow_v2.control SET revision=revision+1,retained_bytes=retained_bytes+v_bytes WHERE singleton;
    INSERT INTO shadow_v2.undo(plan_id,cursor,table_name,operation,before_row,after_row)
        VALUES(v_plan,p.cursor,TG_TABLE_NAME,TG_OP,
               CASE WHEN TG_OP <> 'INSERT' THEN to_jsonb(OLD) END,
               CASE WHEN TG_OP <> 'DELETE' THEN to_jsonb(NEW) END);
    RETURN NULL; -- AFTER trigger
END $$;

CREATE OR REPLACE FUNCTION shadow_v2.finish_step(p_epoch bigint, p_plan bigint, p_cursor bigint)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE p shadow_v2.plans; v_revision bigint;
BEGIN
    p := shadow_v2.fence(p_epoch,p_plan);
    IF p_cursor IS NULL OR p.cursor <> p_cursor OR p.cursor >= p.step_count THEN
        RAISE EXCEPTION 'cursor mismatch';
    END IF;
    UPDATE shadow_v2.control SET revision = revision + 1 WHERE singleton RETURNING revision INTO v_revision;
    UPDATE shadow_v2.plans SET cursor = cursor + 1 WHERE id = p_plan;
    INSERT INTO shadow_v2.journal(plan_id,epoch,revision,cursor,phase)
        VALUES(p_plan,p_epoch,v_revision,p_cursor + 1,'step');
END $$;
