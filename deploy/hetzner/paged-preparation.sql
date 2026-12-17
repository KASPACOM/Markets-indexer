-- Paged admission already limits each evidence row and all retained evidence.
-- Aggregate per-plan ceilings must not reject a fully staged valid block.
-- No data is deleted. Run before deploying the paged-preparation writer.
BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='30s';
ALTER TABLE shadow_v2.plans
    DROP CONSTRAINT plans_step_count_check,
    DROP CONSTRAINT plans_evidence_bytes_check,
    ADD CONSTRAINT plans_step_count_check CHECK(step_count >= 0) NOT VALID,
    ADD CONSTRAINT plans_evidence_bytes_check CHECK(evidence_bytes >= 0) NOT VALID;
COMMIT;
BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='5min';
ALTER TABLE shadow_v2.plans VALIDATE CONSTRAINT plans_step_count_check;
ALTER TABLE shadow_v2.plans VALIDATE CONSTRAINT plans_evidence_bytes_check;
COMMIT;
