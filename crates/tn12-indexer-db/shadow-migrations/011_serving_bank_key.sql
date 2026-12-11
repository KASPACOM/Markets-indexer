-- The bank has a non-null boolean primary key plus CHECK(singleton).
-- Use that existing key for every hot capture/replay lookup and update.
-- Function bodies otherwise preserve the previous fences, bounds and replay.

-- Fail closed if a nonstandard bank no longer has the invariant that makes
-- the predicate equivalent to selecting its only row.
DO $$
BEGIN
    LOCK TABLE serving_v2.bank IN ACCESS SHARE MODE;
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
        WHERE a.attrelid='serving_v2.bank'::regclass AND a.attname='singleton'
          AND a.atttypid='boolean'::regtype AND a.attnotnull AND NOT a.attisdropped
          AND c.relkind='r'
          AND EXISTS(SELECT 1 FROM pg_index i WHERE i.indrelid=a.attrelid
              AND i.indisprimary AND i.indisvalid AND i.indimmediate
              AND i.indnkeyatts=1 AND i.indkey[0]=a.attnum)
          AND EXISTS(SELECT 1 FROM pg_constraint k WHERE k.conrelid=a.attrelid
              AND k.contype='c' AND k.convalidated
              AND pg_get_expr(k.conbin,k.conrelid)='singleton')
          AND NOT EXISTS(SELECT 1 FROM pg_inherits h
              WHERE h.inhparent=a.attrelid OR h.inhrelid=a.attrelid)
    ) THEN
        RAISE EXCEPTION 'serving bank requires its validated singleton key and check';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION shadow_v2.guard_statement() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM serving_v2.bank WHERE singleton AND building AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'serving bank is sealed'; END IF;
    RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION shadow_v2.guard_write() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    capture boolean;
    before_value jsonb := CASE WHEN TG_OP<>'INSERT' THEN to_jsonb(OLD) END;
    after_value jsonb := CASE WHEN TG_OP<>'DELETE' THEN to_jsonb(NEW) END;
    before_key jsonb; after_key jsonb; row_key jsonb;
    prior serving_v2.projection_undo%ROWTYPE;
    eligible boolean := false;
    size bigint; removed_size bigint := 0;
    combined_before jsonb;
BEGIN
    -- The statement guard owns the build epoch; serialize accounting and key
    -- lookup with the same permanent bank row before changing any journal entry.
    SELECT capture_projection INTO STRICT capture FROM serving_v2.bank WHERE singleton FOR UPDATE;
    IF NOT capture THEN RETURN NULL; END IF;
    size:=coalesce(octet_length(before_value::text),0)+coalesce(octet_length(after_value::text),0)+256;
    IF size>8388608 THEN RAISE EXCEPTION 'projection undo row exceeds byte budget'; END IF;

    IF TG_TABLE_SCHEMA='public' AND TG_TABLE_NAME='kcc20_owner_portfolio_assets' THEN
        SELECT EXISTS(
            SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indrelid
            WHERE i.indrelid=TG_RELID AND i.indisprimary AND i.indisvalid
              AND c.relkind='r' AND i.indnkeyatts=2
              AND (SELECT array_agg(a.attname::text ORDER BY k.ord)
                   FROM unnest(i.indkey) WITH ORDINALITY k(num,ord)
                   JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.num
                   WHERE k.ord<=i.indnkeyatts AND a.atttypid='bytea'::regtype)
                  = ARRAY['owner_identifier','canonical_token_id']::text[]
        ) AND NOT EXISTS(
            SELECT 1 FROM pg_index WHERE indrelid=TG_RELID AND NOT indisprimary
              AND (indisunique OR indisexclusion)
        ) AND NOT EXISTS(
            SELECT 1 FROM pg_constraint WHERE contype='f' AND (conrelid=TG_RELID OR confrelid=TG_RELID)
        ) INTO eligible;
        IF before_value IS NOT NULL THEN
            before_key:=jsonb_build_array(before_value->'owner_identifier',before_value->'canonical_token_id');
        END IF;
        IF after_value IS NOT NULL THEN
            after_key:=jsonb_build_array(after_value->'owner_identifier',after_value->'canonical_token_id');
        END IF;
        IF NOT eligible THEN
            -- Do not reconnect to a tagged entry across incompatible history.
            UPDATE serving_v2.projection_undo SET compaction_key=NULL
            WHERE table_name=TG_TABLE_NAME AND compaction_key IS NOT NULL;
        ELSIF before_key IS NOT NULL AND after_key IS NOT NULL AND before_key<>after_key THEN
            UPDATE serving_v2.projection_undo SET compaction_key=NULL
            WHERE table_name=TG_TABLE_NAME AND compaction_key IN (before_key,after_key);
            eligible:=false;
        END IF;
        IF eligible THEN
            row_key:=coalesce(before_key,after_key);
            SELECT * INTO prior FROM serving_v2.projection_undo
            WHERE table_name=TG_TABLE_NAME AND compaction_key=row_key;
            IF FOUND THEN
                IF prior.after_row IS DISTINCT FROM before_value THEN
                    RAISE EXCEPTION 'portfolio undo preimage mismatch';
                END IF;
                combined_before:=prior.before_row;
                size:=coalesce(octet_length(combined_before::text),0)+coalesce(octet_length(after_value::text),0)+256;
                IF size>8388608 THEN
                    -- Each raw event still meets the bound. Keep both records.
                    UPDATE serving_v2.projection_undo SET compaction_key=NULL WHERE id=prior.id;
                    row_key:=NULL;
                    size:=coalesce(octet_length(before_value::text),0)+coalesce(octet_length(after_value::text),0)+256;
                ELSE
                    DELETE FROM serving_v2.projection_undo WHERE id=prior.id;
                    removed_size:=prior.charged_bytes;
                    before_value:=combined_before;
                END IF;
            END IF;
        END IF;
    END IF;
    IF row_key IS NOT NULL AND before_value IS NOT DISTINCT FROM after_value THEN
        -- Only this schema-checked, FK-free table can cancel a net-zero event.
        UPDATE serving_v2.bank SET projection_bytes=projection_bytes-removed_size WHERE singleton;
        RETURN NULL;
    END IF;
    UPDATE serving_v2.bank SET projection_bytes=projection_bytes-removed_size+size WHERE singleton;
    INSERT INTO serving_v2.projection_undo(table_name,before_row,after_row,charged_bytes,compaction_key)
    VALUES(TG_TABLE_NAME,before_value,after_value,size,row_key);
    RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION serving_v2.apply_row(p_table text,p_before jsonb,p_after jsonb)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE keys text; predicate text; columns text; assignments text;
        actual jsonb; target regclass; key_row jsonb;
        entry_replication_role text:=current_setting('session_replication_role');
BEGIN
    PERFORM 1 FROM serving_v2.bank WHERE singleton AND building AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR UPDATE;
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
               string_agg(format('t.%1$I=k.%1$I',a.attname),' AND ' ORDER BY u.ord)
        INTO keys,predicate
        FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY u(num,ord)
        JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=u.num
        WHERE i.indrelid=target AND i.indisprimary AND u.ord<=i.indnkeyatts;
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
    IF entry_replication_role<>'replica' THEN
        PERFORM set_config('session_replication_role','replica',true);
    END IF;
    IF p_after IS NULL THEN
        EXECUTE format('DELETE FROM %s t USING jsonb_populate_record(NULL::%s,$1) k WHERE %s',target,target,predicate) USING key_row;
    ELSIF p_before IS NULL THEN
        EXECUTE format('INSERT INTO %s (%s) OVERRIDING SYSTEM VALUE SELECT %s FROM jsonb_populate_record(NULL::%s,$1)',target,columns,columns,target) USING p_after;
    ELSE
        EXECUTE format('UPDATE %s t SET %s FROM jsonb_populate_record(NULL::%s,$1) r,jsonb_populate_record(NULL::%s,$2) k WHERE %s',target,assignments,target,target,predicate) USING p_after,key_row;
    END IF;
    IF entry_replication_role<>'replica' THEN
        PERFORM set_config('session_replication_role',entry_replication_role,true);
    END IF;

END $$;

CREATE OR REPLACE FUNCTION serving_v2.apply_delta(p_id bigint,p_table text,p_before jsonb,p_after jsonb)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE v_cursor bigint;
BEGIN
    SELECT delta_cursor INTO STRICT v_cursor FROM serving_v2.bank WHERE singleton AND building AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR UPDATE;
    IF p_id<=v_cursor THEN RETURN; END IF;
    PERFORM serving_v2.apply_row(p_table,p_before,p_after);
    UPDATE serving_v2.bank SET delta_cursor=p_id,verified=false WHERE singleton;
END $$;

CREATE OR REPLACE FUNCTION serving_v2.apply_page(p_rows jsonb)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE r jsonb; previous_id bigint:=0; next_id bigint; charged bigint:=0;
BEGIN
    PERFORM 1 FROM serving_v2.bank WHERE singleton AND building
      AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'serving bank is sealed'; END IF;
    IF p_rows IS NULL OR jsonb_typeof(p_rows)<>'array' THEN
        RAISE EXCEPTION 'invalid serving page';
    END IF;
    IF jsonb_array_length(p_rows)>128 OR octet_length(p_rows::text)>16777216 THEN
        RAISE EXCEPTION 'serving page exceeds budget';
    END IF;
    FOR r IN SELECT value FROM jsonb_array_elements(p_rows) LOOP
        next_id:=(r->>'id')::bigint;
        IF next_id IS NULL OR next_id<=previous_id THEN
            RAISE EXCEPTION 'serving page must have strictly ordered positive ids';
        END IF;
        previous_id:=next_id;
        charged:=charged+coalesce(octet_length(nullif(r->'before_row','null'::jsonb)::text),0)
                        +coalesce(octet_length(nullif(r->'after_row','null'::jsonb)::text),0)+256;
        IF charged>16777216 THEN RAISE EXCEPTION 'serving page exceeds budget'; END IF;
        PERFORM serving_v2.apply_delta(next_id,r->>'table_name',
                    nullif(r->'before_row','null'::jsonb),nullif(r->'after_row','null'::jsonb));
    END LOOP;
    RETURN (SELECT delta_cursor FROM serving_v2.bank WHERE singleton);
END $$;

CREATE OR REPLACE FUNCTION serving_v2.reverse_page()
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,public
SET session_replication_role=replica AS $$
DECLARE r record; changed integer:=0; ids bigint[]; payload jsonb;
        charged bigint; page_count integer; pure boolean; table_name text;
        target regclass; predicate text; deleted integer;
BEGIN
    PERFORM 1 FROM serving_v2.bank WHERE singleton AND building AND NOT capture_projection
      AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'serving bank sealed or capturing projection'; END IF;
    SELECT array_agg(p.id ORDER BY p.id DESC),jsonb_agg(p.after_row ORDER BY p.id DESC),
           sum(p.charged_bytes),count(*),
           bool_and(p.before_row IS NULL AND p.after_row IS NOT NULL)
             AND count(DISTINCT p.table_name)=1,min(p.table_name)
    INTO ids,payload,charged,page_count,pure,table_name
    FROM (
        SELECT * FROM (
            SELECT p.*,sum(p.charged_bytes) OVER(ORDER BY p.id DESC) AS bytes
            FROM (SELECT * FROM serving_v2.projection_undo ORDER BY id DESC LIMIT 128) p
        ) bounded WHERE bytes<=16777216
    ) p;
    IF page_count=0 THEN
        IF EXISTS(SELECT 1 FROM serving_v2.projection_undo) THEN
            RAISE EXCEPTION 'projection undo page exceeds byte budget';
        END IF;
        RETURN 0;
    END IF;
    IF pure AND page_count>1 THEN
        SELECT c.oid::regclass INTO target FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public' AND c.relname=table_name AND c.relkind='r'
          AND c.relname<>'_sqlx_migrations';
        IF target IS NOT NULL THEN
            EXECUTE format('LOCK TABLE %s IN ROW EXCLUSIVE MODE',target);
            -- Bulk DELETE is restricted to ordinary relations with no custom
            -- replica triggers, rewrite rules, inheritance or row filtering.
            IF EXISTS(SELECT 1 FROM pg_class WHERE oid=target AND (relrowsecurity OR relforcerowsecurity))
               OR EXISTS(SELECT 1 FROM pg_inherits WHERE inhparent=target OR inhrelid=target)
               OR EXISTS(SELECT 1 FROM pg_rewrite WHERE ev_class=target)
               OR EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=target AND tgenabled IN ('R','A')) THEN
                target:=NULL;
            ELSE
                SELECT string_agg(format('t.%1$I=k.%1$I',a.attname),' AND ' ORDER BY u.ord)
                INTO predicate
                FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY u(num,ord)
                JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=u.num
                WHERE i.indrelid=target AND i.indisprimary AND i.indisvalid AND i.indimmediate
                  AND u.ord<=i.indnkeyatts;
                IF predicate IS NULL THEN target:=NULL; END IF;
            END IF;
        END IF;
    END IF;
    IF target IS NOT NULL THEN
        EXECUTE format('DELETE FROM %s t USING jsonb_array_elements($1) e(row_data), LATERAL jsonb_populate_record(NULL::%s,e.row_data) k WHERE %s AND to_jsonb(t)=e.row_data',target,target,predicate)
          USING payload;
        GET DIAGNOSTICS deleted=ROW_COUNT;
        IF deleted<>page_count THEN RAISE EXCEPTION 'delta preimage mismatch: %',table_name; END IF;
        DELETE FROM serving_v2.projection_undo WHERE id=ANY(ids);
        UPDATE serving_v2.bank SET projection_bytes=projection_bytes-charged WHERE singleton;
        RETURN page_count;
    END IF;
    FOR r IN SELECT * FROM serving_v2.projection_undo WHERE id=ANY(ids) ORDER BY id DESC LOOP
        PERFORM serving_v2.apply_row(r.table_name,r.after_row,r.before_row);
        DELETE FROM serving_v2.projection_undo WHERE id=r.id;
        UPDATE serving_v2.bank SET projection_bytes=projection_bytes-r.charged_bytes WHERE singleton;
        changed:=changed+1;
    END LOOP;
    RETURN changed;
END $$;

REVOKE ALL ON FUNCTION serving_v2.apply_row(text,jsonb,jsonb), serving_v2.apply_delta(bigint,text,jsonb,jsonb), serving_v2.apply_page(jsonb), serving_v2.reverse_page() FROM PUBLIC;
