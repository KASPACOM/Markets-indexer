-- Existing serving banks need the same removal lookup as newly seeded banks.
-- Run through serving.py migrate under the canonical builder lock.
CREATE INDEX IF NOT EXISTS direct_sync_removals
ON shadow_v2.acceptance_events(block_hash,plan_id,cursor) WHERE kind='removed';
