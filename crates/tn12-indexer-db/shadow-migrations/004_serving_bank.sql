-- Applied only to an empty dedicated serving database by the seed tool.
CREATE SCHEMA serving_v2;
CREATE TABLE serving_v2.bank (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    bank text NOT NULL CHECK(bank IN ('a','b')),
    instance_id uuid NOT NULL,
    network text NOT NULL,
    decoder_revision text NOT NULL,
    sequence bigint NOT NULL DEFAULT 0,
    delta_cursor bigint NOT NULL DEFAULT 0,
    revision bigint NOT NULL DEFAULT 0,
    reorg_epoch bigint NOT NULL DEFAULT 0,
    checkpoint_hash bytea NOT NULL,
    building boolean NOT NULL DEFAULT true,
    build_epoch bigint NOT NULL DEFAULT 0,
    verified boolean NOT NULL DEFAULT false,
    capture_projection boolean NOT NULL DEFAULT false,
    projection_bytes bigint NOT NULL DEFAULT 0 CHECK(projection_bytes BETWEEN 0 AND 134217728)
);
CREATE TABLE serving_v2.projection_undo (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    table_name text NOT NULL,before_row jsonb,after_row jsonb,
    charged_bytes bigint NOT NULL
);
CREATE SCHEMA shadow_v2;
CREATE TABLE shadow_v2.identity (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    network text NOT NULL, instance_id uuid NOT NULL, format_version integer NOT NULL CHECK(format_version=3)
);
CREATE TABLE shadow_v2.control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    ready boolean NOT NULL DEFAULT false, generation bigint NOT NULL DEFAULT 0,
    active_plan bigint, checkpoint_hash bytea, checkpoint_score bigint,
    history_start_hash bytea, history_start_score bigint, history_start_ms bigint,
    seed_manifest jsonb, revision bigint NOT NULL DEFAULT 0,
    retained_bytes bigint NOT NULL DEFAULT 0, max_retained_bytes bigint NOT NULL DEFAULT 1,
    epoch bigint NOT NULL DEFAULT 0, source_checked_at timestamptz, source_validated boolean NOT NULL DEFAULT false
);
INSERT INTO shadow_v2.control DEFAULT VALUES;
CREATE TABLE shadow_v2.acceptance_events (
    plan_id bigint NOT NULL, cursor bigint NOT NULL, kind text NOT NULL,
    txid bytea, block_hash bytea NOT NULL, PRIMARY KEY(plan_id,cursor)
);
CREATE INDEX ON shadow_v2.acceptance_events(txid,plan_id DESC,cursor DESC) WHERE kind='accepted';
CREATE INDEX direct_sync_removals ON shadow_v2.acceptance_events(block_hash,plan_id,cursor) WHERE kind='removed';
-- Only retained genesis bodies used by API completeness checks, not transport history.
CREATE TABLE shadow_v2.steps (
    plan_id bigint NOT NULL, ordinal bigint NOT NULL, kind text NOT NULL, evidence jsonb NOT NULL,
    PRIMARY KEY(plan_id,ordinal)
);

-- Public triggers from the source dump resolve here. They cannot acquire
-- canonical authority; the bank has no canonical control/functions or journal.
CREATE FUNCTION shadow_v2.guard_statement() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM serving_v2.bank WHERE building AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'serving bank is sealed'; END IF;
    RETURN NULL;
END $$;
CREATE FUNCTION shadow_v2.guard_write() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE size bigint;
BEGIN
    IF (SELECT capture_projection FROM serving_v2.bank) THEN
        size:=coalesce(octet_length(to_jsonb(OLD)::text),0)+coalesce(octet_length(to_jsonb(NEW)::text),0)+256;
        IF size>8388608 THEN RAISE EXCEPTION 'projection undo row exceeds byte budget'; END IF;
        UPDATE serving_v2.bank SET projection_bytes=projection_bytes+size;
        INSERT INTO serving_v2.projection_undo(table_name,before_row,after_row,charged_bytes)
        VALUES(TG_TABLE_NAME,CASE WHEN TG_OP<>'INSERT' THEN to_jsonb(OLD) END,
               CASE WHEN TG_OP<>'DELETE' THEN to_jsonb(NEW) END,size);
    END IF;
    RETURN NULL;
END $$;
CREATE FUNCTION shadow_v2.reject_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'serving bank truncate prohibited'; END $$;

-- Applying change records is privileged only within this isolated DB. Normal
-- API roles get SELECT, never EXECUTE on this function or table write grants.
CREATE FUNCTION serving_v2.apply_row(p_table text,p_before jsonb,p_after jsonb)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE keys text; predicate text; columns text; assignments text;
        actual jsonb; target regclass; key_row jsonb;
BEGIN
    PERFORM 1 FROM serving_v2.bank WHERE building AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'serving bank is sealed'; END IF;
    SELECT c.oid::regclass INTO target FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname='public' AND c.relname=p_table AND c.relkind='r' AND c.relname<>'_sqlx_migrations';
    IF target IS NULL OR (p_before IS NULL AND p_after IS NULL) THEN RAISE EXCEPTION 'invalid delta target'; END IF;
    SELECT string_agg(format('%I',a.attname),',' ORDER BY u.ord),
           string_agg(format('t.%1$I IS NOT DISTINCT FROM k.%1$I',a.attname),' AND ' ORDER BY u.ord)
    INTO keys,predicate
    FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY u(num,ord)
    JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=u.num
    WHERE i.indrelid=target AND i.indisprimary;
    IF keys IS NULL THEN RAISE EXCEPTION 'delta table requires primary key: %',p_table; END IF;
    key_row:=coalesce(p_before,p_after);
    EXECUTE format('SELECT to_jsonb(t) FROM %s t,jsonb_populate_record(NULL::%s,$1) k WHERE %s',target,target,predicate)
        INTO actual USING key_row;
    IF actual IS DISTINCT FROM p_before THEN RAISE EXCEPTION 'delta preimage mismatch: %',p_table; END IF;
    SELECT string_agg(format('%I',attname),',' ORDER BY attnum),
           string_agg(format('%1$I=r.%1$I',attname),',' ORDER BY attnum)
    INTO columns,assignments FROM pg_attribute
    WHERE attrelid=target AND attnum>0 AND NOT attisdropped AND attgenerated='';
    -- Replay captured effects, including cascades, exactly once. Do not execute
    -- source triggers a second time. Constraint checks run before verification.
    PERFORM set_config('session_replication_role','replica',true);
    IF p_after IS NULL THEN
        EXECUTE format('DELETE FROM %s t USING jsonb_populate_record(NULL::%s,$1) k WHERE %s',target,target,predicate) USING key_row;
    ELSIF p_before IS NULL THEN
        EXECUTE format('INSERT INTO %s (%s) OVERRIDING SYSTEM VALUE SELECT %s FROM jsonb_populate_record(NULL::%s,$1)',target,columns,columns,target) USING p_after;
    ELSE
        EXECUTE format('UPDATE %s t SET %s FROM jsonb_populate_record(NULL::%s,$1) r,jsonb_populate_record(NULL::%s,$2) k WHERE %s',target,assignments,target,target,predicate) USING p_after,key_row;
    END IF;
    PERFORM set_config('session_replication_role','origin',true);

END $$;
CREATE FUNCTION serving_v2.apply_delta(p_id bigint,p_table text,p_before jsonb,p_after jsonb)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE v_cursor bigint;
BEGIN
    SELECT delta_cursor INTO STRICT v_cursor FROM serving_v2.bank WHERE building AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR UPDATE;
    IF p_id<=v_cursor THEN RETURN; END IF;
    PERFORM serving_v2.apply_row(p_table,p_before,p_after);
    UPDATE serving_v2.bank SET delta_cursor=p_id,verified=false;
END $$;
REVOKE ALL ON FUNCTION serving_v2.apply_row(text,jsonb,jsonb),
    serving_v2.apply_delta(bigint,text,jsonb,jsonb) FROM PUBLIC;
