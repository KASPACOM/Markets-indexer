-- Use the enforced singleton primary key; ownership and locking are unchanged.
CREATE OR REPLACE FUNCTION shadow_v2.fence(p_epoch bigint, p_plan bigint)
RETURNS shadow_v2.plans LANGUAGE plpgsql AS $$
DECLARE c shadow_v2.control; p shadow_v2.plans;
BEGIN
    SELECT * INTO STRICT c FROM shadow_v2.control WHERE singleton FOR UPDATE;
    IF p_epoch IS NULL OR p_plan IS NULL OR c.epoch <> p_epoch OR c.owner_id IS NULL
        OR c.active_plan IS DISTINCT FROM p_plan THEN
        RAISE EXCEPTION 'stale owner or plan' USING ERRCODE = '55000';
    END IF;
    SELECT * INTO STRICT p FROM shadow_v2.plans WHERE id = p_plan;
    IF p.status <> 'applying' THEN
        RAISE EXCEPTION 'plan sealed' USING ERRCODE = '55000';
    END IF;
    PERFORM set_config('shadow_v2.epoch', p_epoch::text, true);
    PERFORM set_config('shadow_v2.plan', p_plan::text, true);
    UPDATE shadow_v2.control SET heartbeat_at = clock_timestamp() WHERE singleton;
    RETURN p;
END $$;

