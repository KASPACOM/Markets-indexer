-- Opt-in maintenance schema. Install while holding the permanent control lock.
-- No public state is deleted. This retires only proven unrelated transport data.
CREATE TABLE IF NOT EXISTS shadow_v2.retention_floor (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    plan_id bigint NOT NULL DEFAULT 0,
    scan_plan bigint NOT NULL DEFAULT 0,
    scan_ordinal bigint NOT NULL DEFAULT -1,
    blue_score bigint NOT NULL DEFAULT 0,
    retired_steps bigint NOT NULL DEFAULT 0,
    reclaimed_logical_bytes bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO shadow_v2.retention_floor(singleton) VALUES(true) ON CONFLICT DO NOTHING;

CREATE OR REPLACE FUNCTION shadow_v2.guard_retention_plan() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.target_score < (SELECT blue_score FROM shadow_v2.retention_floor) THEN
        RAISE EXCEPTION 'plan crosses retained recovery boundary';
    END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION shadow_v2.guard_retention_step() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.kind='remove' AND coalesce(NEW.evidence->>'hash','') !~ '^[0-9a-fA-F]{64}$' THEN
        RAISE EXCEPTION 'invalid removal hash';
    END IF;
    IF NEW.kind='remove' AND EXISTS (
        SELECT 1 FROM public.blocks b,shadow_v2.retention_floor f
        WHERE b.hash=decode(NEW.evidence->>'hash','hex') AND b.blue_score<=f.blue_score
    ) THEN
        RAISE EXCEPTION 'reorg crosses retained recovery boundary';
    END IF;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS shadow_retention_plan ON shadow_v2.plans;
CREATE TRIGGER shadow_retention_plan BEFORE INSERT ON shadow_v2.plans
FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_retention_plan();
DROP TRIGGER IF EXISTS shadow_retention_step ON shadow_v2.steps;
CREATE TRIGGER shadow_retention_step BEFORE INSERT ON shadow_v2.steps
FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_retention_step();

CREATE TABLE IF NOT EXISTS shadow_v2.semantic_evidence_pins (
    plan_id bigint NOT NULL,
    cursor bigint NOT NULL,
    logical_bytes bigint NOT NULL CHECK(logical_bytes>0),
    PRIMARY KEY(plan_id,cursor)
);
DROP TRIGGER IF EXISTS immutable_semantic_pin ON shadow_v2.semantic_evidence_pins;
CREATE TRIGGER immutable_semantic_pin BEFORE UPDATE OR DELETE ON shadow_v2.semantic_evidence_pins
FOR EACH ROW EXECUTE FUNCTION shadow_v2.immutable_record();
REVOKE ALL ON shadow_v2.semantic_evidence_pins FROM PUBLIC;

DO $$
DECLARE permission record; role_name text;
BEGIN
    FOR permission IN
        SELECT a.grantee FROM pg_class c,
          LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a
        WHERE c.oid='shadow_v2.control'::regclass AND a.privilege_type='SELECT'
    LOOP
        role_name:=CASE WHEN permission.grantee=0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(permission.grantee)) END;
        EXECUTE format('GRANT SELECT ON shadow_v2.semantic_evidence_pins TO %s',role_name);
    END LOOP;
END $$;


-- Database-side eligibility repeats the conservative classifier. A caller cannot
-- use the maintenance marker to delete relevant or unclassified evidence.
CREATE OR REPLACE FUNCTION shadow_v2.unrelated_transport(body jsonb) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE item jsonb; pk text := '^(0000)?(20[0-9a-f]{64}ac|21[0-9a-f]{66}ab)$';
BEGIN
    IF body->'_direct_sync' = 'true'::jsonb THEN RETURN false; END IF;
    IF body->'version' IS DISTINCT FROM '0'::jsonb
       OR jsonb_typeof(body->'outputs') IS DISTINCT FROM 'array'
       OR jsonb_typeof(body->'inputs') IS DISTINCT FROM 'array' THEN RETURN false; END IF;
    IF jsonb_array_length(body->'outputs')=0 THEN RETURN false; END IF;
    FOR item IN SELECT value FROM jsonb_array_elements(body->'outputs') LOOP
        IF jsonb_typeof(item) IS DISTINCT FROM 'object'
           OR (item->'covenant' IS NOT NULL AND item->'covenant'<>'null'::jsonb)
           OR (item->'covenant_id' IS NOT NULL AND item->'covenant_id'<>'null'::jsonb)
           OR coalesce(item->>'script_public_key','') !~ pk THEN RETURN false; END IF;
    END LOOP;
    IF body->>'subnetwork_id'='0100000000000000000000000000000000000000' THEN
        RETURN jsonb_array_length(body->'inputs')=0;
    END IF;
    IF body->>'subnetwork_id' IS DISTINCT FROM '0000000000000000000000000000000000000000'
       OR coalesce(body->>'payload','')<>'' OR jsonb_array_length(body->'inputs')=0 THEN RETURN false; END IF;
    FOR item IN SELECT value FROM jsonb_array_elements(body->'inputs') LOOP
        IF jsonb_typeof(item) IS DISTINCT FROM 'object'
           OR coalesce(item->>'previous_outpoint_script','') !~ pk THEN RETURN false; END IF;
    END LOOP;
    RETURN true;
END $$;

CREATE OR REPLACE FUNCTION shadow_v2.immutable_record() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p bigint; o bigint; body jsonb;
BEGIN
    IF TG_OP='DELETE' AND TG_TABLE_SCHEMA='shadow_v2' AND TG_TABLE_NAME IN ('steps','undo')
       AND current_setting('shadow_v2.retire_unrelated',true)='on' THEN
        PERFORM 1 FROM shadow_v2.control WHERE owner_id IS NULL AND active_plan IS NULL FOR UPDATE;
        IF NOT FOUND THEN RAISE EXCEPTION 'retention requires idle ownership'; END IF;
        p:=OLD.plan_id;
        IF TG_TABLE_NAME='steps' THEN o:=OLD.ordinal; body:=OLD.evidence;
        ELSE
            IF OLD.table_name<>'blocks' THEN RAISE EXCEPTION 'semantic undo cannot be retired'; END IF;
            o:=OLD.cursor;
            SELECT evidence INTO body FROM shadow_v2.steps WHERE plan_id=p AND ordinal=o AND kind='apply';
        END IF;
        IF shadow_v2.unrelated_transport(body)
           AND EXISTS(SELECT 1 FROM shadow_v2.control WHERE owner_id IS NULL AND active_plan IS NULL)
           AND EXISTS(SELECT 1 FROM shadow_v2.retention_floor f JOIN shadow_v2.plans owned ON owned.id=p WHERE f.plan_id>=p AND f.blue_score>=owned.target_score)
           AND EXISTS(SELECT 1 FROM shadow_v2.plans WHERE id=p AND status='completed' AND created_at<clock_timestamp()-interval '7 days')
           AND NOT EXISTS(SELECT 1 FROM shadow_v2.undo WHERE plan_id=p AND cursor=o AND table_name<>'blocks')
           AND NOT EXISTS(SELECT 1 FROM shadow_v2.semantic_evidence_pins WHERE plan_id=p AND cursor=o)
           AND NOT EXISTS(
               SELECT 1 FROM shadow_v2.acceptance_events a JOIN shadow_v2.steps repair
               ON repair.kind='funding_repair' AND repair.evidence @> jsonb_build_object('parents',jsonb_build_array(jsonb_build_object('transaction_id',encode(a.txid,'hex'))))
               WHERE a.plan_id=p AND a.cursor=o AND a.kind='accepted'
           ) THEN
            RETURN OLD;
        END IF;
    END IF;
    RAISE EXCEPTION 'shadow evidence is append only';
END $$;
