-- Additive isolated-DEV upgrade. Scheduler state must never mutate guarded
-- public deferred-decoding rows outside an admitted canonical plan.
BEGIN;
SET LOCAL lock_timeout='5s';
CREATE TABLE IF NOT EXISTS shadow_v2.identity_repair_schedule (
    deferred_sequence bigint NOT NULL,
    txid bytea NOT NULL CHECK (octet_length(txid) = 32),
    block_hash bytea NOT NULL CHECK (octet_length(block_hash) = 32),
    evidence jsonb NOT NULL CHECK (octet_length(evidence::text) <= 8388608),
    evidence_digest bytea GENERATED ALWAYS AS
        (pg_catalog.sha256(convert_to(evidence::text, 'UTF8'))) STORED
        CHECK (octet_length(evidence_digest) = 32),
    attempts bigint NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_retry_at_ms bigint NOT NULL DEFAULT 0,
    last_error text,
    last_attempt_revision text,
    pruned_at_ms bigint,
    PRIMARY KEY (deferred_sequence, txid, block_hash, evidence_digest)
);
CREATE INDEX IF NOT EXISTS shadow_identity_repair_schedule_due
    ON shadow_v2.identity_repair_schedule(next_retry_at_ms, deferred_sequence)
    WHERE pruned_at_ms IS NULL;
COMMIT;
