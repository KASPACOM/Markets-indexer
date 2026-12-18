-- Execute after committing 017 so validation never retains its exclusive DDL lock.
ALTER TABLE shadow_v2.plans VALIDATE CONSTRAINT plans_step_count_check;
ALTER TABLE shadow_v2.plans VALIDATE CONSTRAINT plans_evidence_bytes_check;
