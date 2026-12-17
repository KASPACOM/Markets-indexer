-- Apply on the canonical DEV database before starting the raised-budget writer.
-- JSONB text includes whitespace absent from the source's compact JSON, so its
-- allowance is twice the 256 MiB serialized source-plan bound.
BEGIN;
SET LOCAL lock_timeout='2s';
SET LOCAL statement_timeout='30s';
ALTER TABLE shadow_v2.plans DROP CONSTRAINT plans_evidence_bytes_check;
ALTER TABLE shadow_v2.plans ADD CONSTRAINT plans_evidence_bytes_check
    CHECK (evidence_bytes BETWEEN 0 AND 536870912) NOT VALID;
ALTER TABLE shadow_v2.plans DROP CONSTRAINT plans_step_count_check;
ALTER TABLE shadow_v2.plans ADD CONSTRAINT plans_step_count_check
    CHECK (step_count BETWEEN 0 AND 262144) NOT VALID;
COMMIT;
-- Validation scans without holding the exclusive ALTER lock over the scan.
BEGIN;
SET LOCAL lock_timeout='2s';
SET LOCAL statement_timeout='30s';
ALTER TABLE shadow_v2.plans VALIDATE CONSTRAINT plans_evidence_bytes_check;
ALTER TABLE shadow_v2.plans VALIDATE CONSTRAINT plans_step_count_check;
COMMIT;
