-- Explicit, transactional, offline migration. Never part of automatic startup.
LOCK TABLE shadow_v2.control IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM shadow_v2.identity WHERE format_version=1)
       OR EXISTS (SELECT 1 FROM shadow_v2.control WHERE active_plan IS NOT NULL OR owner_id IS NOT NULL)
       OR NOT EXISTS (SELECT 1 FROM shadow_v2.control WHERE checkpoint_hash IS NOT NULL
                     AND source_validated AND length(seed_manifest->>'decoder_revision')>0) THEN
        RAISE EXCEPTION 'split migration requires an idle verified format-1 database';
    END IF;
END $$;
ALTER TABLE shadow_v2.identity DROP CONSTRAINT identity_format_version_check;
ALTER TABLE shadow_v2.identity ADD CHECK (format_version IN (1,2));
UPDATE shadow_v2.identity SET format_version=2;
UPDATE shadow_v2.control SET ready=false;

ALTER TABLE shadow_v2.plans ADD COLUMN source_epoch bigint;

CREATE TABLE shadow_v2.completions (
    sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    plan_id bigint NOT NULL UNIQUE REFERENCES shadow_v2.plans,
    base_hash bytea NOT NULL CHECK(octet_length(base_hash)=32),
    target_hash bytea NOT NULL CHECK(octet_length(target_hash)=32),
    target_score bigint NOT NULL,
    revision bigint NOT NULL,
    decoder_revision text NOT NULL CHECK(length(decoder_revision)>0),
    undo_end bigint NOT NULL,
    reorg_epoch bigint NOT NULL,
    metadata jsonb NOT NULL,
    completed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER immutable_completion BEFORE UPDATE OR DELETE ON shadow_v2.completions
FOR EACH ROW EXECUTE FUNCTION shadow_v2.immutable_record();

-- Does not share the canonical mutation lock. Readers pin a bank, not control.
CREATE TABLE shadow_v2.serving (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    bank text CHECK(bank IN ('a','b')),
    sequence bigint NOT NULL DEFAULT 0,
    generation bigint NOT NULL DEFAULT 0,
    reorg_epoch bigint NOT NULL DEFAULT 0,
    ready boolean NOT NULL DEFAULT false,
    invalidation_pending boolean NOT NULL DEFAULT false,
    checkpoint_hash bytea,
    checkpoint_score bigint,
    checkpoint_ms bigint,
    verified_at timestamptz
);
INSERT INTO shadow_v2.serving DEFAULT VALUES;
CREATE TABLE shadow_v2.bank_progress (
    bank text PRIMARY KEY CHECK(bank IN ('a','b')),
    sequence bigint NOT NULL DEFAULT 0,
    revision bigint NOT NULL DEFAULT 0,
    checkpoint_hash bytea,
    reorg_epoch bigint NOT NULL DEFAULT 0
);
INSERT INTO shadow_v2.bank_progress(bank) VALUES('a'),('b');

CREATE TABLE shadow_v2.repair_queue (
    txid bytea PRIMARY KEY CHECK(octet_length(txid)=32),
    attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),
    next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','prepared','admitted','complete')),
    plan_id bigint REFERENCES shadow_v2.plans,
    base_hash bytea,
    base_revision bigint,
    evidence jsonb CHECK(octet_length(evidence::text)<=8388608),
    last_error text CHECK(length(last_error)<=512),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX ON shadow_v2.repair_queue(next_attempt_at) WHERE state='pending';
CREATE TABLE shadow_v2.worker_watermarks (
    worker text PRIMARY KEY, cursor bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO shadow_v2.worker_watermarks(worker) VALUES('history_prepare');

CREATE FUNCTION shadow_v2.queue_repair(p_txid bytea) RETURNS void LANGUAGE sql AS $$
    INSERT INTO shadow_v2.repair_queue(txid) VALUES(p_txid)
    ON CONFLICT(txid) DO UPDATE SET state='pending',plan_id=NULL,evidence=NULL,
        next_attempt_at=greatest(shadow_v2.repair_queue.next_attempt_at,clock_timestamp()+interval '5 seconds')
    WHERE shadow_v2.repair_queue.state='complete'
       OR (shadow_v2.repair_queue.state='admitted' AND EXISTS(
           SELECT 1 FROM shadow_v2.plans p WHERE p.id=shadow_v2.repair_queue.plan_id AND p.status='completed'));
$$;

CREATE FUNCTION shadow_v2.begin_canonical(p_epoch bigint,p_base bytea,p_target bytea,
    p_score bigint,p_steps jsonb,p_source_epoch bigint DEFAULT NULL) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE c shadow_v2.control; v_plan bigint; v_bytes bigint;
BEGIN
    SELECT * INTO STRICT c FROM shadow_v2.control FOR UPDATE;
    IF p_epoch IS NULL OR c.epoch<>p_epoch OR c.owner_id IS NULL THEN
        RAISE EXCEPTION 'stale owner' USING ERRCODE='55000';
    END IF;
    IF c.active_plan IS NOT NULL THEN RAISE EXCEPTION 'unfinished plan must be resumed'; END IF;
    IF c.checkpoint_hash IS DISTINCT FROM p_base THEN RAISE EXCEPTION 'base checkpoint mismatch'; END IF;
    IF p_steps IS NULL OR jsonb_typeof(p_steps)<>'array' THEN RAISE EXCEPTION 'steps must be an array'; END IF;
    IF EXISTS(SELECT 1 FROM jsonb_array_elements(p_steps) s WHERE s->>'kind'='remove') THEN
        -- API requests hold the shared form through response construction.
        -- Invalidate before any reversal, even if a process dies after begin.
        PERFORM pg_advisory_xact_lock(73421001);
        UPDATE shadow_v2.serving SET ready=false,invalidation_pending=true,
            reorg_epoch=reorg_epoch+CASE WHEN p_source_epoch IS NULL THEN 1 ELSE 0 END;
    END IF;
    IF p_source_epoch IS NULL THEN SELECT reorg_epoch INTO p_source_epoch FROM shadow_v2.serving; END IF;
    IF p_source_epoch > (SELECT reorg_epoch FROM shadow_v2.serving) THEN RAISE EXCEPTION 'future source observation epoch'; END IF;
    v_bytes:=octet_length(p_steps::text);
    INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes,source_epoch)
        VALUES(p_base,p_target,p_score,ARRAY['ingestor'],jsonb_array_length(p_steps),v_bytes,p_source_epoch) RETURNING id INTO v_plan;
    INSERT INTO shadow_v2.steps(plan_id,ordinal,kind,evidence)
        SELECT v_plan,ord-1,item->>'kind',item->'evidence'
        FROM jsonb_array_elements(p_steps) WITH ORDINALITY AS s(item,ord);
    UPDATE shadow_v2.control SET active_plan=v_plan,ready=false,heartbeat_at=clock_timestamp(),retained_bytes=retained_bytes+v_bytes;
    INSERT INTO shadow_v2.journal(plan_id,epoch,revision,cursor,phase) VALUES(v_plan,p_epoch,c.revision,0,'begin');
    RETURN v_plan;
END $$;

CREATE FUNCTION shadow_v2.complete_canonical(p_epoch bigint,p_plan bigint,p_revision bigint)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE p shadow_v2.plans; c shadow_v2.control; v_sequence bigint;
BEGIN
    p:=shadow_v2.fence(p_epoch,p_plan);
    SELECT * INTO STRICT c FROM shadow_v2.control;
    IF p_revision IS NULL OR p_revision<>c.revision OR p.cursor<>p.step_count THEN
        RAISE EXCEPTION 'verification revision or cursor mismatch';
    END IF;
    IF NOT c.source_validated THEN RAISE EXCEPTION 'seed requires live source validation'; END IF;
    IF p.required_consumers<>ARRAY['ingestor'] OR NOT EXISTS(
        SELECT 1 FROM shadow_v2.consumers WHERE plan_id=p_plan AND consumer='ingestor'
        AND cursor=p.cursor AND target_hash=p.target_hash AND revision=p_revision AND epoch=p_epoch) THEN
        RAISE EXCEPTION 'canonical consumer missing or stale';
    END IF;
    -- Sealing, checkpoint advancement and durable change boundary are one commit.
    UPDATE shadow_v2.plans SET status='sealed',sealed_revision=p_revision,published_epoch=p_epoch WHERE id=p_plan;
    UPDATE shadow_v2.plans SET status='completed' WHERE id=p_plan;
    UPDATE shadow_v2.control SET completed_plan=p_plan,active_plan=NULL,owner_id=NULL,heartbeat_at=NULL,
        ready=false,checkpoint_hash=p.target_hash,checkpoint_score=p.target_score;
    INSERT INTO shadow_v2.completions(plan_id,base_hash,target_hash,target_score,revision,
        decoder_revision,undo_end,reorg_epoch,metadata)
    SELECT p_plan,p.base_hash,p.target_hash,p.target_score,p_revision,
        c.seed_manifest->>'decoder_revision',coalesce((SELECT max(id) FROM shadow_v2.undo WHERE plan_id=p_plan),0),
        p.source_epoch,to_jsonb(control)
    FROM shadow_v2.serving s CROSS JOIN shadow_v2.control control
    RETURNING sequence INTO v_sequence;
    UPDATE shadow_v2.serving SET invalidation_pending=false WHERE reorg_epoch=p.source_epoch;
    UPDATE shadow_v2.repair_queue SET state='complete',updated_at=clock_timestamp() WHERE plan_id=p_plan AND state='admitted';
    INSERT INTO shadow_v2.journal(plan_id,epoch,revision,cursor,phase)
        VALUES(p_plan,p_epoch,p_revision,p.cursor,'canonical_complete');
    RETURN v_sequence;
END $$;

-- A caller cannot accidentally reuse the old in-place publication protocol.
CREATE OR REPLACE FUNCTION shadow_v2.begin_plan(p_epoch bigint,p_base bytea,p_target bytea,p_score bigint,p_consumers text[],p_steps jsonb)
RETURNS bigint LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'format 2 requires canonical completion protocol'; END $$;
CREATE OR REPLACE FUNCTION shadow_v2.publish(p_epoch bigint,p_plan bigint,p_revision bigint)
RETURNS void LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'format 2 requires canonical completion protocol'; END $$;
CREATE OR REPLACE FUNCTION shadow_v2.release(p_epoch bigint,p_plan bigint)
RETURNS void LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'format 2 requires canonical completion protocol'; END $$;

-- Until both bank acknowledgements and recovery closure support reclamation,
-- reject retirement rather than silently deleting a bank's unconsumed deltas.
CREATE FUNCTION shadow_v2.pin_split_evidence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'split evidence retirement requires bank and replay-floor qualification'; END $$;
CREATE TRIGGER split_evidence_pin BEFORE DELETE ON shadow_v2.undo
FOR EACH ROW EXECUTE FUNCTION shadow_v2.pin_split_evidence();
CREATE TRIGGER split_steps_pin BEFORE DELETE ON shadow_v2.steps
FOR EACH ROW EXECUTE FUNCTION shadow_v2.pin_split_evidence();
REVOKE ALL ON FUNCTION shadow_v2.begin_canonical(bigint,bytea,bytea,bigint,jsonb,bigint),
    shadow_v2.complete_canonical(bigint,bigint,bigint) FROM PUBLIC;
