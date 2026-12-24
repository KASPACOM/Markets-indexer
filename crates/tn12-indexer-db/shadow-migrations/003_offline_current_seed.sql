-- Explicit isolated offline seed only. Ordinary plan/step limits stay unchanged.
-- Historical fresh-DEV installations may predate ordinary current-step support.
ALTER TABLE shadow_v2.steps DROP CONSTRAINT steps_kind_check;
ALTER TABLE shadow_v2.steps ADD CONSTRAINT steps_kind_check
    CHECK (kind IN ('apply','remove','anchor','funding_repair','current'));
ALTER TABLE shadow_v2.plans ADD COLUMN offline_current_seed boolean NOT NULL DEFAULT false;
ALTER TABLE shadow_v2.steps ADD COLUMN offline_current_seed boolean NOT NULL DEFAULT false;
ALTER TABLE shadow_v2.plans DROP CONSTRAINT plans_evidence_bytes_check;
ALTER TABLE shadow_v2.plans ADD CHECK (
    evidence_bytes BETWEEN 0 AND CASE WHEN offline_current_seed THEN 268566528 ELSE 67108864 END
    AND (NOT offline_current_seed OR (step_count=1 AND base_hash=target_hash))
);
ALTER TABLE shadow_v2.steps DROP CONSTRAINT steps_evidence_check;
ALTER TABLE shadow_v2.steps ADD CHECK (
    octet_length(evidence::text) <= CASE WHEN offline_current_seed THEN 268500992 ELSE 8388608 END
    AND (NOT offline_current_seed OR (kind='current' AND ordinal=0))
);

CREATE FUNCTION shadow_v2.offline_seed_empty() RETURNS boolean LANGUAGE sql STABLE AS $$
SELECT COALESCE((SELECT source_validated AND seed_manifest->>'format'='tn10-fresh-dev/1'
    AND checkpoint_hash=history_start_hash AND checkpoint_score=history_start_score
    AND NOT EXISTS(SELECT 1 FROM covenants)
    AND NOT EXISTS(SELECT 1 FROM covenant_utxos)
    AND NOT EXISTS(SELECT 1 FROM covenant_actions)
    AND NOT EXISTS(SELECT 1 FROM indexer_deferred_decodes)
    AND NOT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events)
    AND NOT EXISTS(SELECT 1 FROM blocks WHERE hash<>history_start_hash)
    FROM shadow_v2.control WHERE singleton),false)
$$;

CREATE FUNCTION shadow_v2.offline_seed_plan_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' THEN
        IF OLD.offline_current_seed IS DISTINCT FROM NEW.offline_current_seed THEN
            RAISE EXCEPTION 'offline seed plan identity is immutable';
        END IF;
    ELSIF NEW.offline_current_seed THEN
        IF NOT shadow_v2.offline_seed_empty() OR NEW.step_count<>1 OR NEW.base_hash<>NEW.target_hash
           OR NOT EXISTS(SELECT 1 FROM shadow_v2.control WHERE history_start_hash=NEW.base_hash AND history_start_score=NEW.target_score AND active_plan IS NULL) THEN
            RAISE EXCEPTION 'offline seed requires empty fresh DEV at unchanged floor';
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER offline_seed_plan_guard BEFORE INSERT OR UPDATE ON shadow_v2.plans
FOR EACH ROW EXECUTE FUNCTION shadow_v2.offline_seed_plan_guard();

CREATE FUNCTION shadow_v2.offline_seed_step_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p shadow_v2.plans; m jsonb; c shadow_v2.control; i shadow_v2.identity;
BEGIN
    SELECT * INTO STRICT p FROM shadow_v2.plans WHERE id=NEW.plan_id;
    IF NEW.offline_current_seed IS DISTINCT FROM p.offline_current_seed THEN
        RAISE EXCEPTION 'offline seed step and plan disagree';
    END IF;
    IF NOT NEW.offline_current_seed THEN
        IF NEW.evidence->>'format'='tn10-offline-current-seed/1' THEN
            RAISE EXCEPTION 'offline evidence requires dedicated seed admission';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO STRICT c FROM shadow_v2.control;
    SELECT * INTO STRICT i FROM shadow_v2.identity;
    IF NOT shadow_v2.offline_seed_empty() OR NEW.ordinal<>0 OR NEW.kind<>'current'
       OR NEW.evidence->>'format' IS DISTINCT FROM 'tn10-offline-current-seed/1'
       OR jsonb_typeof(NEW.evidence->'manifestText') IS DISTINCT FROM 'string'
       OR octet_length(NEW.evidence->>'manifestText')>134217728
       OR NOT COALESCE((NEW.evidence->>'fileDigest') ~ '^[0-9a-f]{64}$',false)
       OR NEW.evidence - ARRAY['format','manifestText','fileDigest','anchor','checkpoint'] <> '{}'::jsonb THEN
        RAISE EXCEPTION 'invalid offline seed evidence';
    END IF;
    m := (NEW.evidence->>'manifestText')::jsonb;
    IF jsonb_typeof(m->'outputs') IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'offline seed outputs must be an array';
    END IF;
    IF m->>'format' IS DISTINCT FROM 'tn10-offline-current-seed/1'
       OR m->>'network' IS DISTINCT FROM 'testnet-10' OR i.network<>'testnet-10'
       OR m->>'instanceId' IS DISTINCT FROM i.instance_id::text
       OR m->>'floorHash' IS DISTINCT FROM encode(c.history_start_hash,'hex')
       OR jsonb_array_length(m->'outputs') NOT BETWEEN 1 AND 4096
       OR m - ARRAY['format','network','instanceId','floorHash','outputs'] <> '{}'::jsonb
       OR NEW.evidence->'anchor'->>'hash' IS DISTINCT FROM encode(p.base_hash,'hex')
       OR NEW.evidence->'anchor'->>'score' IS DISTINCT FROM p.target_score::text
       OR NEW.evidence->'checkpoint'->>'hash' IS DISTINCT FROM encode(p.base_hash,'hex')
       OR NEW.evidence->'checkpoint'->>'score' IS DISTINCT FROM p.target_score::text THEN
        RAISE EXCEPTION 'offline seed identity, floor or output bound mismatch';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER offline_seed_step_guard BEFORE INSERT ON shadow_v2.steps
FOR EACH ROW EXECUTE FUNCTION shadow_v2.offline_seed_step_guard();

CREATE FUNCTION shadow_v2.begin_offline_current_seed(p_epoch bigint, p_evidence jsonb)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE c shadow_v2.control; v_plan bigint; v_bytes bigint;
BEGIN
    SELECT * INTO STRICT c FROM shadow_v2.control FOR UPDATE;
    IF p_epoch IS NULL OR c.epoch<>p_epoch OR c.owner_id IS NULL OR c.active_plan IS NOT NULL THEN
        RAISE EXCEPTION 'offline seed ownership or active plan mismatch' USING ERRCODE='55000';
    END IF;
    IF NOT shadow_v2.offline_seed_empty() THEN
        RAISE EXCEPTION 'offline seed requires empty fresh DEV at unchanged floor';
    END IF;
    v_bytes := octet_length(jsonb_build_array(jsonb_build_object('kind','current','evidence',p_evidence))::text);
    INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes,offline_current_seed)
        VALUES(c.history_start_hash,c.history_start_hash,c.history_start_score,ARRAY['ingestor','projection'],1,v_bytes,true) RETURNING id INTO v_plan;
    INSERT INTO shadow_v2.steps(plan_id,ordinal,kind,evidence,offline_current_seed) VALUES(v_plan,0,'current',p_evidence,true);
    UPDATE shadow_v2.control SET active_plan=v_plan,ready=false,heartbeat_at=clock_timestamp(),retained_bytes=retained_bytes+v_bytes;
    INSERT INTO shadow_v2.journal(plan_id,epoch,revision,cursor,phase) VALUES(v_plan,p_epoch,c.revision,0,'begin');
    RETURN v_plan;
END $$;
