-- Durable ahead-of-checkpoint obligations, separate from expiring API requests.
CREATE TABLE IF NOT EXISTS shadow_v2.direct_sync (
    txid bytea PRIMARY KEY CHECK (octet_length(txid)=32),
    block_hash bytea NOT NULL CHECK (octet_length(block_hash)=32),
    score bigint NOT NULL CHECK (score>=0),
    identity jsonb NOT NULL CHECK (octet_length(identity::text)<=1048576),
    decoder text NOT NULL,
    plan_id bigint NOT NULL REFERENCES shadow_v2.plans,
    ordinal bigint GENERATED ALWAYS AS IDENTITY,
    verified_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS direct_sync_block ON shadow_v2.direct_sync(block_hash);
ALTER TABLE shadow_v2.tx_sync_requests ADD COLUMN IF NOT EXISTS attempted_at timestamptz;
-- Captured state effects remain in the normal public-table undo journal. This
-- metadata may change only while its writer owns an unsealed plan.
CREATE OR REPLACE FUNCTION shadow_v2.guard_direct_sync() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE c shadow_v2.control; p shadow_v2.plans;
BEGIN
    SELECT * INTO STRICT c FROM shadow_v2.control FOR UPDATE;
    p := shadow_v2.fence(current_setting('shadow_v2.epoch')::bigint,
                         current_setting('shadow_v2.plan')::bigint);
    IF TG_OP='INSERT' AND NEW.plan_id<>p.id THEN
        RAISE EXCEPTION 'direct sync plan identity mismatch';
    END IF;
    IF TG_OP='UPDATE' AND ROW(NEW.txid,NEW.block_hash,NEW.score,NEW.identity,NEW.decoder,NEW.plan_id,NEW.ordinal)
        IS DISTINCT FROM ROW(OLD.txid,OLD.block_hash,OLD.score,OLD.identity,OLD.decoder,OLD.plan_id,OLD.ordinal) THEN
        RAISE EXCEPTION 'direct sync evidence is immutable';
    END IF;
    IF TG_OP='INSERT' AND (SELECT count(*) FROM shadow_v2.direct_sync)>=128 THEN
        RAISE EXCEPTION 'direct sync outstanding transaction budget exceeded';
    END IF;
    RETURN CASE WHEN TG_OP='DELETE' THEN OLD ELSE NEW END;
END $$;
DROP TRIGGER IF EXISTS direct_sync_guard ON shadow_v2.direct_sync;
CREATE TRIGGER direct_sync_guard BEFORE INSERT OR UPDATE OR DELETE ON shadow_v2.direct_sync
    FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_direct_sync();
ALTER TABLE shadow_v2.control ADD COLUMN IF NOT EXISTS direct_sync_verified boolean NOT NULL DEFAULT true;
ALTER TABLE shadow_v2.control ADD COLUMN IF NOT EXISTS direct_sync_enabled boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS direct_sync_removals ON shadow_v2.acceptance_events(block_hash,plan_id,cursor) WHERE kind='removed';
DROP TRIGGER IF EXISTS direct_sync_truncate ON shadow_v2.direct_sync;
CREATE TRIGGER direct_sync_truncate BEFORE TRUNCATE ON shadow_v2.direct_sync
    EXECUTE FUNCTION shadow_v2.reject_truncate();
