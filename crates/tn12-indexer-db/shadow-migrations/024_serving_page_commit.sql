-- Serving banks only. Replay remains ordered and preimage checked.
-- Hold the owner row through the entire atomic page; write its cursor once.
CREATE OR REPLACE FUNCTION serving_v2.apply_page(p_rows jsonb)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,public
SET session_replication_role=replica AS $$
DECLARE r jsonb; previous_id bigint:=0; next_id bigint; charged bigint:=0; initial_cursor bigint; committed_cursor bigint;
BEGIN
    SELECT delta_cursor INTO initial_cursor FROM serving_v2.bank WHERE singleton AND building
      AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'serving bank is sealed'; END IF;
    committed_cursor:=initial_cursor;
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
        IF next_id>initial_cursor THEN
            PERFORM serving_v2.apply_row(r->>'table_name',
                        nullif(r->'before_row','null'::jsonb),nullif(r->'after_row','null'::jsonb));
            committed_cursor:=next_id;
        END IF;
    END LOOP;
    IF committed_cursor>initial_cursor THEN
        UPDATE serving_v2.bank SET delta_cursor=committed_cursor,verified=false WHERE singleton;
    END IF;
    RETURN committed_cursor;
END $$;

REVOKE ALL ON FUNCTION serving_v2.apply_page(jsonb) FROM PUBLIC;
