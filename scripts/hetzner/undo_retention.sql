-- Explicit opt-in installation. No automatic startup or deletion.
-- Source bodies, acceptance receipts and public state stay intact.
-- Semantic undo is opt-in and leaves permanent, charged relevance pins.
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM shadow_v2.identity WHERE format_version=2) THEN
  RAISE EXCEPTION 'undo retirement requires format 2';
 END IF;
END $$;
CREATE TABLE IF NOT EXISTS shadow_v2.recovery_bases (
    manifest_sha256 text PRIMARY KEY CHECK(manifest_sha256 ~ '^[0-9a-f]{64}$'),
    instance_id uuid NOT NULL,
    decoder_revision text NOT NULL,
    completion_sequence bigint NOT NULL CHECK(completion_sequence>=0),
    revision bigint NOT NULL CHECK(revision>=0),
    restore_receipt jsonb NOT NULL,
    local_artifacts jsonb NOT NULL,
    verified_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
   WHERE c.relnamespace='shadow_v2'::regnamespace AND c.relname='undo_retirement_maturity'
     AND i.indrelid='shadow_v2.completions'::regclass AND i.indisvalid AND i.indisready) THEN
  RAISE EXCEPTION 'install and validate undo_retention_index.sql outside a transaction first';
 END IF;
END $$;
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


CREATE TABLE IF NOT EXISTS shadow_v2.undo_retention (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    floor_sequence bigint NOT NULL DEFAULT 0,
    scan_id bigint NOT NULL DEFAULT 0,
    reclaimed_bytes bigint NOT NULL DEFAULT 0,
    retired_rows bigint NOT NULL DEFAULT 0
);
INSERT INTO shadow_v2.undo_retention DEFAULT VALUES ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS shadow_v2.undo_retirement_batches (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    manifest_sha256 text NOT NULL REFERENCES shadow_v2.recovery_bases,
    floor_sequence bigint NOT NULL,
    first_undo_id bigint NOT NULL,
    last_undo_id bigint NOT NULL,
    rows integer NOT NULL CHECK(rows BETWEEN 1 AND 128),
    reclaimed_bytes bigint NOT NULL CHECK(reclaimed_bytes BETWEEN 1 AND 8388608),
    owner_epoch bigint NOT NULL,
    active_plan bigint,
    retired_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE OR REPLACE FUNCTION shadow_v2.guard_undo_retirement() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE c shadow_v2.control; r shadow_v2.undo_retention; seq bigint;
BEGIN
    -- Every non-block deletion needs both an explicit mode and a durable pin.
    IF TG_TABLE_NAME<>'undo' OR TG_OP<>'DELETE'
       OR current_setting('shadow_v2.retire_block_undo',true) IS DISTINCT FROM 'on'
    THEN RAISE EXCEPTION 'split evidence retirement is not qualified'; END IF;
    IF OLD.table_name<>'blocks' AND (
       current_setting('shadow_v2.retire_semantic_undo',true) IS DISTINCT FROM 'on'
       OR NOT EXISTS(SELECT 1 FROM shadow_v2.semantic_evidence_pins p
                     WHERE p.plan_id=OLD.plan_id AND p.cursor=OLD.cursor))
    THEN RAISE EXCEPTION 'semantic undo requires a permanent relevance pin'; END IF;
    SELECT * INTO STRICT c FROM shadow_v2.control WHERE singleton FOR UPDATE;
    SELECT * INTO STRICT r FROM shadow_v2.undo_retention WHERE singleton;
    SELECT x.sequence INTO seq FROM shadow_v2.completions x JOIN shadow_v2.plans p ON p.id=x.plan_id
      WHERE p.id=OLD.plan_id AND p.status='completed' AND p.created_at<clock_timestamp()-interval '7 days'
      AND x.completed_at<clock_timestamp()-interval '7 days' AND OLD.id<=x.undo_end;
    IF seq IS NULL OR c.active_plan=OLD.plan_id OR seq>r.floor_sequence
       OR NOT EXISTS(SELECT 1 FROM shadow_v2.recovery_bases b,shadow_v2.identity i
           WHERE b.manifest_sha256=current_setting('shadow_v2.retire_base',true)
           AND b.instance_id=i.instance_id AND i.format_version=2
           AND b.decoder_revision=c.seed_manifest->>'decoder_revision'
           AND b.completion_sequence>=seq)
       OR (SELECT count(*) FROM shadow_v2.bank_progress p JOIN shadow_v2.completions x ON x.sequence=p.sequence
           WHERE p.bank IN ('a','b') AND p.sequence>=seq AND p.revision=x.revision
             AND p.checkpoint_hash=x.target_hash AND p.reorg_epoch=x.reorg_epoch)<>2
    THEN RAISE EXCEPTION 'undo retirement dependency or bank proof failed'; END IF;
    RETURN OLD;
END $$;

-- Preserve append-only behavior everywhere except the doubly guarded undo path.
-- The old unrelated-body retirement protocol remains disabled in format 2.
CREATE OR REPLACE FUNCTION shadow_v2.immutable_record() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' AND TG_TABLE_SCHEMA='shadow_v2' AND TG_TABLE_NAME='undo'
       AND current_setting('shadow_v2.retire_block_undo',true)='on' THEN
        RETURN OLD; -- guard_undo_retirement performs all checks on this same row.
    END IF;
    RAISE EXCEPTION 'shadow evidence is append only';
END $$;
DROP TRIGGER IF EXISTS split_evidence_pin ON shadow_v2.undo;
CREATE TRIGGER split_evidence_pin BEFORE DELETE ON shadow_v2.undo
FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_undo_retirement();

-- Row locks require UPDATE privilege. Keep the projector read-only on control;
-- this fixed-path trigger takes only the recovery-floor lock as its trusted owner.
-- Do not lock control here: publication already holds serving, whereas canonical
-- completion takes control before serving. Retirement locks control then this
-- floor row before reading acknowledgements, preventing a regression race.
CREATE OR REPLACE FUNCTION shadow_v2.guard_bank_retention_floor() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE minimum_sequence bigint;
BEGIN
    SELECT floor_sequence INTO STRICT minimum_sequence
      FROM shadow_v2.undo_retention WHERE singleton FOR SHARE;
    IF NEW.sequence<minimum_sequence THEN
        RAISE EXCEPTION 'bank crosses undo recovery floor; restore a verified base';
    END IF;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS undo_retention_bank_floor ON shadow_v2.bank_progress;
CREATE TRIGGER undo_retention_bank_floor BEFORE INSERT OR UPDATE ON shadow_v2.bank_progress
FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_bank_retention_floor();

REVOKE ALL ON shadow_v2.recovery_bases,shadow_v2.undo_retention,shadow_v2.undo_retirement_batches FROM PUBLIC;
REVOKE ALL ON FUNCTION shadow_v2.guard_undo_retirement(),shadow_v2.guard_bank_retention_floor() FROM PUBLIC;

-- Installation can run as the database administrator while serving workers use
-- the existing restricted control reader. Only the replay floor is public to
-- those readers; recovery artifacts and maintenance writes stay restricted.
DO $$
DECLARE permission record; role_name text;
BEGIN
    FOR permission IN
        SELECT a.grantee FROM pg_class c,
          LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a
        WHERE c.oid='shadow_v2.control'::regclass AND a.privilege_type='SELECT'
    LOOP
        role_name:=CASE WHEN permission.grantee=0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(permission.grantee)) END;
        EXECUTE format('GRANT SELECT ON shadow_v2.undo_retention TO %s',role_name);
    END LOOP;
END $$;
