-- Additive format-2 capability. Does not transition formats or advance history.
-- Run while canonical writer is drained; safe to apply repeatedly.
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM shadow_v2.identity WHERE format_version=2)
       OR EXISTS (SELECT 1 FROM shadow_v2.control WHERE active_plan IS NOT NULL OR owner_id IS NOT NULL) THEN
        RAISE EXCEPTION 'split direct migration requires an idle format-2 writer';
    END IF;
END $$;
ALTER TABLE shadow_v2.control ADD COLUMN IF NOT EXISTS direct_verified_at timestamptz;
ALTER TABLE shadow_v2.control ADD COLUMN IF NOT EXISTS direct_verified_epoch bigint;
-- Transaction action snapshots are an independent bounded serving view. They
-- survive ahead-ledger retirement so historical absorption cannot revoke a
-- valid receipt while global history still lags. Removal is checked at read.
CREATE TABLE IF NOT EXISTS shadow_v2.direct_publications (
    txid bytea PRIMARY KEY CHECK(octet_length(txid)=32),
    block_hash bytea NOT NULL CHECK(octet_length(block_hash)=32),
    plan_id bigint NOT NULL REFERENCES shadow_v2.plans,
    actions jsonb NOT NULL CHECK(jsonb_typeof(actions)='array' AND octet_length(actions::text)<=262144),
    published_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS direct_publications_age ON shadow_v2.direct_publications(published_at,txid);
CREATE OR REPLACE FUNCTION shadow_v2.guard_direct_publication() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p shadow_v2.plans;
BEGIN
    p:=shadow_v2.fence(current_setting('shadow_v2.epoch')::bigint,current_setting('shadow_v2.plan')::bigint);
    IF TG_OP<>'DELETE' THEN
        IF NEW.plan_id<>p.id OR NOT EXISTS(SELECT 1 FROM shadow_v2.direct_sync d WHERE d.txid=NEW.txid AND d.block_hash=NEW.block_hash AND d.plan_id=p.id) THEN
            RAISE EXCEPTION 'direct publication acceptance mismatch';
        END IF;
        IF TG_OP='INSERT' AND (SELECT count(*) FROM shadow_v2.direct_publications)>=1024 THEN
            RAISE EXCEPTION 'direct publication row budget exceeded';
        END IF;
        IF (SELECT coalesce(sum(octet_length(actions::text)),0) FROM shadow_v2.direct_publications)+octet_length(NEW.actions::text)-(CASE WHEN TG_OP='UPDATE' THEN octet_length(OLD.actions::text) ELSE 0 END)>67108864 THEN
            RAISE EXCEPTION 'direct publication byte budget exceeded';
        END IF;
    END IF;
    RETURN CASE WHEN TG_OP='DELETE' THEN OLD ELSE NEW END;
END $$;
DROP TRIGGER IF EXISTS direct_publication_guard ON shadow_v2.direct_publications;
CREATE TRIGGER direct_publication_guard BEFORE INSERT OR UPDATE OR DELETE ON shadow_v2.direct_publications
FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_direct_publication();
DROP TRIGGER IF EXISTS direct_publication_truncate ON shadow_v2.direct_publications;
CREATE TRIGGER direct_publication_truncate BEFORE TRUNCATE ON shadow_v2.direct_publications
EXECUTE FUNCTION shadow_v2.reject_truncate();

-- Budget measurement and eviction use exactly the persisted jsonb text bytes.
-- Evict only the oldest absorbed prefix needed; active ahead proofs are pinned.
CREATE OR REPLACE FUNCTION shadow_v2.publish_direct_actions(p_txid bytea,p_block bytea,p_plan bigint,p_actions jsonb)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE p shadow_v2.plans; v_count bigint; v_bytes bigint; v_old bigint; v_new bigint; victim record;
BEGIN
    p:=shadow_v2.fence(current_setting('shadow_v2.epoch')::bigint,current_setting('shadow_v2.plan')::bigint);
    IF p.id<>p_plan THEN RAISE EXCEPTION 'direct publication plan mismatch'; END IF;
    v_new:=octet_length(p_actions::text);
    IF p_actions IS NULL OR jsonb_typeof(p_actions)<>'array' OR v_new>262144 THEN
        RAISE EXCEPTION 'direct action publication byte budget exceeded';
    END IF;
    SELECT octet_length(actions::text) INTO v_old FROM shadow_v2.direct_publications WHERE txid=p_txid;
    SELECT count(*)+CASE WHEN v_old IS NULL THEN 1 ELSE 0 END,
           coalesce(sum(octet_length(actions::text)),0)-coalesce(v_old,0)+v_new
    INTO v_count,v_bytes FROM shadow_v2.direct_publications;
    FOR victim IN SELECT q.txid,octet_length(q.actions::text) AS bytes
                  FROM shadow_v2.direct_publications q WHERE q.txid<>p_txid
                  AND NOT EXISTS(SELECT 1 FROM shadow_v2.direct_sync d WHERE d.txid=q.txid)
                  ORDER BY q.published_at,q.txid
    LOOP
        EXIT WHEN v_count<=1024 AND v_bytes<=67108864;
        DELETE FROM shadow_v2.direct_publications WHERE txid=victim.txid;
        v_count:=v_count-1; v_bytes:=v_bytes-victim.bytes;
    END LOOP;
    IF v_count>1024 OR v_bytes>67108864 THEN RAISE EXCEPTION 'direct publication capacity pending'; END IF;
    -- BEFORE INSERT runs before conflict resolution. A replacement must use
    -- UPDATE directly so full-capacity stores do not charge a fictitious row.
    IF v_old IS NULL THEN
        INSERT INTO shadow_v2.direct_publications(txid,block_hash,plan_id,actions)
            VALUES(p_txid,p_block,p_plan,p_actions);
    ELSE
        UPDATE shadow_v2.direct_publications SET block_hash=p_block,plan_id=p_plan,
            actions=p_actions,published_at=clock_timestamp() WHERE txid=p_txid;
    END IF;
END $$;
REVOKE ALL ON FUNCTION shadow_v2.publish_direct_actions(bytea,bytea,bigint,jsonb) FROM PUBLIC;
