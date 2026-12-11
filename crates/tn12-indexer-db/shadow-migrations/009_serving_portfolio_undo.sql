-- Serving banks only. Existing records stay exact replay inputs.
ALTER TABLE serving_v2.projection_undo ADD COLUMN IF NOT EXISTS compaction_key jsonb;
CREATE UNIQUE INDEX IF NOT EXISTS projection_undo_compaction_key
ON serving_v2.projection_undo(table_name,compaction_key) WHERE compaction_key IS NOT NULL;
-- Reapplication is also a barrier after an older capture function ran.
UPDATE serving_v2.projection_undo SET compaction_key=NULL WHERE compaction_key IS NOT NULL;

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
    SELECT capture_projection INTO STRICT capture FROM serving_v2.bank FOR UPDATE;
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
        UPDATE serving_v2.bank SET projection_bytes=projection_bytes-removed_size;
        RETURN NULL;
    END IF;
    UPDATE serving_v2.bank SET projection_bytes=projection_bytes-removed_size+size;
    INSERT INTO serving_v2.projection_undo(table_name,before_row,after_row,charged_bytes,compaction_key)
    VALUES(TG_TABLE_NAME,before_value,after_value,size,row_key);
    RETURN NULL;
END $$;
