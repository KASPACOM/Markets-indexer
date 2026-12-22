-- Apply to canonical and both serving databases before enabling the fast read.
-- The private counter is derived state, transactionally paired with each row.
LOCK TABLE public.indexer_deferred_decodes IN SHARE ROW EXCLUSIVE MODE;
CREATE TABLE IF NOT EXISTS shadow_v2.identity_pending_count (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    pending bigint NOT NULL CHECK(pending>=0)
);
INSERT INTO shadow_v2.identity_pending_count(singleton,pending)
SELECT true,count(*) FROM public.indexer_deferred_decodes
WHERE status='pending' AND reason LIKE 'identity_dependency:%'
ON CONFLICT(singleton) DO UPDATE SET pending=excluded.pending;
CREATE OR REPLACE FUNCTION shadow_v2.account_identity_pending() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE delta bigint:=0;
BEGIN
    IF TG_OP<>'INSERT' THEN
        delta:=delta-((OLD.status='pending' AND OLD.reason LIKE 'identity_dependency:%')::integer);
    END IF;
    IF TG_OP<>'DELETE' THEN
        delta:=delta+((NEW.status='pending' AND NEW.reason LIKE 'identity_dependency:%')::integer);
    END IF;
    IF delta<>0 THEN
        UPDATE shadow_v2.identity_pending_count SET pending=pending+delta WHERE singleton;
        IF NOT FOUND THEN RAISE EXCEPTION 'identity pending counter absent'; END IF;
    END IF;
    RETURN NULL;
END $$;
DROP TRIGGER IF EXISTS shadow_identity_pending_count ON public.indexer_deferred_decodes;
CREATE TRIGGER shadow_identity_pending_count AFTER INSERT OR UPDATE OR DELETE ON public.indexer_deferred_decodes
FOR EACH ROW EXECUTE FUNCTION shadow_v2.account_identity_pending();
-- Bank replay deliberately disables ordinary triggers. This local derived count
-- must still track the applied row stream, without replaying canonical effects.
ALTER TABLE public.indexer_deferred_decodes ENABLE ALWAYS TRIGGER shadow_identity_pending_count;
REVOKE ALL ON shadow_v2.identity_pending_count FROM PUBLIC;
REVOKE ALL ON FUNCTION shadow_v2.account_identity_pending() FROM PUBLIC;
-- Preserve the existing coordination read/write boundary for newly created state.
DO $$
DECLARE permission record; role_name text;
BEGIN
    FOR permission IN
        SELECT a.grantee,a.privilege_type FROM pg_class c,
          LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a
        WHERE c.oid='shadow_v2.control'::regclass AND a.privilege_type IN ('SELECT','UPDATE')
    LOOP
        role_name:=CASE WHEN permission.grantee=0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(permission.grantee)) END;
        EXECUTE format('GRANT %s ON shadow_v2.identity_pending_count TO %s',permission.privilege_type,role_name);
    END LOOP;
END $$;
