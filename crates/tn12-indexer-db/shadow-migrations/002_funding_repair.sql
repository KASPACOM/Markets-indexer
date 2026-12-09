-- Explicit isolated-DEV upgrade. No data or public-state guards are changed.
BEGIN;
SET LOCAL lock_timeout='5s';
ALTER TABLE shadow_v2.steps DROP CONSTRAINT steps_kind_check;
ALTER TABLE shadow_v2.steps ADD CONSTRAINT steps_kind_check CHECK (kind IN ('apply','remove','anchor','funding_repair','current'));
CREATE INDEX IF NOT EXISTS shadow_acceptance_txid ON shadow_v2.acceptance_events(txid,plan_id DESC,cursor DESC) WHERE kind='accepted';
CREATE INDEX IF NOT EXISTS shadow_funding_proofs ON shadow_v2.steps USING gin(evidence jsonb_path_ops) WHERE kind='funding_repair';
COMMIT;
