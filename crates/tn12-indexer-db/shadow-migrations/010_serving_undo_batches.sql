-- Additive serving-bank migration. Batch only a frozen pure-insert undo page.
-- Full afterimages, counts, fences and page bookkeeping remain transactional.
CREATE OR REPLACE FUNCTION serving_v2.reverse_page()
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,public
SET session_replication_role=replica AS $$
DECLARE r record; changed integer:=0; ids bigint[]; payload jsonb;
        charged bigint; page_count integer; pure boolean; table_name text;
        target regclass; predicate text; deleted integer;
BEGIN
    PERFORM 1 FROM serving_v2.bank WHERE building AND NOT capture_projection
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
        UPDATE serving_v2.bank SET projection_bytes=projection_bytes-charged;
        RETURN page_count;
    END IF;
    FOR r IN SELECT * FROM serving_v2.projection_undo WHERE id=ANY(ids) ORDER BY id DESC LOOP
        PERFORM serving_v2.apply_row(r.table_name,r.after_row,r.before_row);
        DELETE FROM serving_v2.projection_undo WHERE id=r.id;
        UPDATE serving_v2.bank SET projection_bytes=projection_bytes-r.charged_bytes;
        changed:=changed+1;
    END LOOP;
    RETURN changed;
END $$;
REVOKE ALL ON FUNCTION serving_v2.reverse_page() FROM PUBLIC;
