-- Invalidate tags across rollback/reapplication; preserve records and accounting.
UPDATE serving_v2.projection_undo SET compaction_key=NULL
WHERE table_name IN ('kcc20_market_summaries','kcc20_owner_orders','kcc20_projection_state') AND compaction_key IS NOT NULL;

-- Extend bounded net undo to FK-free market/order/watermark rows.
-- Text keys require deterministic equality; foreign/extra unique keys fall back.
CREATE OR REPLACE FUNCTION shadow_v2.guard_write() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    capture boolean;
    key_columns text[];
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

    IF TG_TABLE_SCHEMA='public' AND TG_TABLE_NAME IN ('kcc20_owner_portfolio_assets','kcc20_token_summaries',
        'kcc20_market_summaries','kcc20_owner_orders','kcc20_projection_state') THEN
        key_columns := CASE TG_TABLE_NAME
            WHEN 'kcc20_token_summaries' THEN ARRAY['token_id']::text[]
            WHEN 'kcc20_market_summaries' THEN ARRAY['token_id']::text[]
            WHEN 'kcc20_owner_orders' THEN ARRAY['order_id']::text[]
            WHEN 'kcc20_projection_state' THEN ARRAY['name']::text[]
            ELSE ARRAY['owner_identifier','canonical_token_id']::text[] END;
        SELECT EXISTS(
            SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indrelid
            WHERE i.indrelid=TG_RELID AND i.indisprimary AND i.indisvalid
              AND c.relkind='r' AND i.indnkeyatts=cardinality(key_columns)
              AND (SELECT array_agg(a.attname::text ORDER BY k.ord)
                   FROM unnest(i.indkey) WITH ORDINALITY k(num,ord)
                   JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.num
                   WHERE k.ord<=i.indnkeyatts AND (a.atttypid='bytea'::regtype
                     OR (a.atttypid='text'::regtype AND EXISTS(
                         SELECT 1 FROM pg_collation coll WHERE coll.oid=a.attcollation
                           AND coll.collisdeterministic))))
                  = key_columns
        ) AND NOT EXISTS(
            SELECT 1 FROM pg_index WHERE indrelid=TG_RELID AND NOT indisprimary
              AND (indisunique OR indisexclusion)
        ) AND NOT EXISTS(
            SELECT 1 FROM pg_constraint WHERE contype='f' AND (conrelid=TG_RELID OR confrelid=TG_RELID)
        ) INTO eligible;
        IF before_value IS NOT NULL THEN
            SELECT jsonb_agg(before_value->k.name ORDER BY k.ord) INTO before_key
            FROM unnest(key_columns) WITH ORDINALITY AS k(name,ord);
        END IF;
        IF after_value IS NOT NULL THEN
            SELECT jsonb_agg(after_value->k.name ORDER BY k.ord) INTO after_key
            FROM unnest(key_columns) WITH ORDINALITY AS k(name,ord);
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
