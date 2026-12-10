-- Additive, replayable migration for dedicated serving banks only.
-- Keep the existing per-row preimage and epoch checks. One call commits a
-- bounded ordered page and its checkpoint together, without client round trips.
CREATE OR REPLACE FUNCTION serving_v2.apply_page(p_rows jsonb)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE r jsonb; previous_id bigint:=0; next_id bigint; charged bigint:=0;
BEGIN
    PERFORM 1 FROM serving_v2.bank WHERE building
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
    RETURN (SELECT delta_cursor FROM serving_v2.bank);
END $$;

CREATE OR REPLACE FUNCTION serving_v2.reverse_page()
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE r record; changed integer:=0;
BEGIN
    PERFORM 1 FROM serving_v2.bank WHERE building AND NOT capture_projection
      AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'serving bank sealed or capturing projection'; END IF;
    FOR r IN SELECT * FROM (
        SELECT p.*,sum(charged_bytes) OVER(ORDER BY id DESC) AS bytes
        FROM (SELECT * FROM serving_v2.projection_undo ORDER BY id DESC LIMIT 128) p
    ) bounded WHERE bytes<=16777216 ORDER BY id DESC LOOP
        PERFORM serving_v2.apply_row(r.table_name,r.after_row,r.before_row);
        DELETE FROM serving_v2.projection_undo WHERE id=r.id;
        UPDATE serving_v2.bank SET projection_bytes=projection_bytes-r.charged_bytes;
        changed:=changed+1;
    END LOOP;
    IF changed=0 AND EXISTS(SELECT 1 FROM serving_v2.projection_undo) THEN
        RAISE EXCEPTION 'projection undo page exceeds byte budget';
    END IF;
    RETURN changed;
END $$;
REVOKE ALL ON FUNCTION serving_v2.apply_page(jsonb),serving_v2.reverse_page() FROM PUBLIC;
