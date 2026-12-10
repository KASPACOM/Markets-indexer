-- Optional metadata cache for serving replay only. Rows are deleted at every
-- commit and roll back with failed pages. AccessShareLock protects each cached
-- table definition until the page transaction ends; no cross-transaction DDL
-- assumptions are made. Canonical and projection row checks remain unchanged.
CREATE OR REPLACE FUNCTION serving_v2.prepare_metadata()
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    CREATE TEMP TABLE IF NOT EXISTS serving_page_metadata (
        table_name text PRIMARY KEY, oid oid NOT NULL,
        pk_columns text NOT NULL, pk_predicate text NOT NULL,
        row_columns text NOT NULL, row_assignments text NOT NULL
    ) ON COMMIT DELETE ROWS;
END $$;
REVOKE ALL ON FUNCTION serving_v2.prepare_metadata() FROM PUBLIC;

CREATE OR REPLACE FUNCTION serving_v2.apply_row(p_table text,p_before jsonb,p_after jsonb)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE keys text; predicate text; columns text; assignments text;
        actual jsonb; target regclass; key_row jsonb;
BEGIN
    PERFORM 1 FROM serving_v2.bank WHERE building AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'serving bank is sealed'; END IF;
    IF to_regclass('pg_temp.serving_page_metadata') IS NOT NULL THEN
        SELECT oid::regclass,pk_columns,pk_predicate,row_columns,row_assignments
        INTO target,keys,predicate,columns,assignments
        FROM pg_temp.serving_page_metadata WHERE table_name=p_table;
    END IF;
    IF target IS NULL THEN
        SELECT c.oid::regclass INTO target FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public' AND c.relname=p_table AND c.relkind='r' AND c.relname<>'_sqlx_migrations';
        IF target IS NULL OR (p_before IS NULL AND p_after IS NULL) THEN RAISE EXCEPTION 'invalid delta target'; END IF;
        EXECUTE format('LOCK TABLE %s IN ACCESS SHARE MODE', target);
        SELECT string_agg(format('%I',a.attname),',' ORDER BY u.ord),
               string_agg(format('t.%1$I IS NOT DISTINCT FROM k.%1$I',a.attname),' AND ' ORDER BY u.ord)
        INTO keys,predicate
        FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY u(num,ord)
        JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=u.num
        WHERE i.indrelid=target AND i.indisprimary;
        IF keys IS NULL THEN RAISE EXCEPTION 'delta table requires primary key: %',p_table; END IF;
        SELECT string_agg(format('%I',attname),',' ORDER BY attnum),
               string_agg(format('%1$I=r.%1$I',attname),',' ORDER BY attnum)
        INTO columns,assignments FROM pg_attribute
        WHERE attrelid=target AND attnum>0 AND NOT attisdropped AND attgenerated='';
        IF to_regclass('pg_temp.serving_page_metadata') IS NOT NULL THEN
            INSERT INTO pg_temp.serving_page_metadata VALUES(p_table,target::oid,keys,predicate,columns,assignments);
        END IF;
    END IF;
    IF p_before IS NULL AND p_after IS NULL THEN RAISE EXCEPTION 'invalid delta target'; END IF;
    key_row:=coalesce(p_before,p_after);
    EXECUTE format('SELECT to_jsonb(t) FROM %s t,jsonb_populate_record(NULL::%s,$1) k WHERE %s',target,target,predicate)
        INTO actual USING key_row;
    IF actual IS DISTINCT FROM p_before THEN RAISE EXCEPTION 'delta preimage mismatch: %',p_table; END IF;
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
