-- Optional isolated-DEV compaction prerequisite. This adds no public table,
-- changes no existing guard, and never retires evidence.
BEGIN;
SET LOCAL lock_timeout='5s';

CREATE TABLE IF NOT EXISTS shadow_v2.authenticated_plain_outputs (
    network text NOT NULL CHECK (length(network) > 0),
    txid bytea NOT NULL CHECK (octet_length(txid) = 32),
    vout integer NOT NULL CHECK (vout >= 0),
    acceptance_plan_id bigint NOT NULL,
    acceptance_cursor bigint NOT NULL CHECK (acceptance_cursor >= 0),
    acceptance_block_hash bytea NOT NULL CHECK (octet_length(acceptance_block_hash) = 32),
    evidence_digest bytea NOT NULL CHECK (octet_length(evidence_digest) = 32),
    amount_sompi bigint NOT NULL CHECK (amount_sompi >= 0),
    script_pubkey bytea NOT NULL CHECK (
        octet_length(script_pubkey) = 34
        AND get_byte(script_pubkey, 0) = 32
        AND get_byte(script_pubkey, 33) = 172
    ),
    script_public_key_address text,
    PRIMARY KEY (network, txid, vout, acceptance_plan_id, acceptance_cursor),
    FOREIGN KEY (acceptance_plan_id, acceptance_cursor)
        REFERENCES shadow_v2.acceptance_events(plan_id, cursor)
);

CREATE INDEX IF NOT EXISTS shadow_authenticated_plain_outputs_current
    ON shadow_v2.authenticated_plain_outputs(txid, vout, acceptance_plan_id DESC, acceptance_cursor DESC);

CREATE OR REPLACE FUNCTION shadow_v2.guard_authenticated_plain_output() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE v_epoch bigint; v_plan bigint;
BEGIN
    v_epoch := nullif(current_setting('shadow_v2.epoch', true), '')::bigint;
    v_plan := nullif(current_setting('shadow_v2.plan', true), '')::bigint;
    IF v_plan IS DISTINCT FROM NEW.acceptance_plan_id THEN
        RAISE EXCEPTION 'authenticated plain-output fact must use its creating plan';
    END IF;
    PERFORM shadow_v2.fence(v_epoch, v_plan);
    IF NOT EXISTS (
        SELECT 1
          FROM shadow_v2.identity i
          JOIN shadow_v2.acceptance_events a
            ON a.plan_id=NEW.acceptance_plan_id AND a.cursor=NEW.acceptance_cursor
           AND a.kind='accepted' AND a.txid=NEW.txid
           AND a.block_hash=NEW.acceptance_block_hash
          JOIN shadow_v2.steps s
            ON s.plan_id=a.plan_id AND s.ordinal=a.cursor AND s.kind='apply'
          CROSS JOIN LATERAL jsonb_array_elements(s.evidence->'outputs') output
         WHERE i.network=NEW.network
           AND NEW.evidence_digest=pg_catalog.sha256(convert_to(s.evidence::text, 'UTF8'))
           AND output->>'index'=NEW.vout::text
           AND output->>'amount'=NEW.amount_sompi::text
           AND decode(output->>'script_public_key','hex')=NEW.script_pubkey
           AND (output->'covenant' IS NULL OR output->'covenant'='null'::jsonb)
           AND (output->'covenant_id' IS NULL OR output->'covenant_id'='null'::jsonb)
           AND (output->>'script_public_key_address') IS NOT DISTINCT FROM NEW.script_public_key_address
    ) THEN
        RAISE EXCEPTION 'authenticated plain-output fact lacks exact accepted evidence';
    END IF;
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS authenticated_plain_output_guard ON shadow_v2.authenticated_plain_outputs;
CREATE TRIGGER authenticated_plain_output_guard
    BEFORE INSERT ON shadow_v2.authenticated_plain_outputs
    FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_authenticated_plain_output();

DROP TRIGGER IF EXISTS immutable_authenticated_plain_outputs ON shadow_v2.authenticated_plain_outputs;
CREATE TRIGGER immutable_authenticated_plain_outputs
    BEFORE UPDATE OR DELETE ON shadow_v2.authenticated_plain_outputs
    FOR EACH ROW EXECUTE FUNCTION shadow_v2.immutable_record();
COMMIT;
