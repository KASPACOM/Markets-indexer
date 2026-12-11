-- Additive format-2 capability. Does not transition formats or advance history.
-- Run while canonical writer is drained; safe to apply repeatedly.
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM shadow_v2.identity WHERE format_version=2)
       OR EXISTS (SELECT 1 FROM shadow_v2.control WHERE active_plan IS NOT NULL OR owner_id IS NOT NULL) THEN
        RAISE EXCEPTION 'split direct migration requires an idle format-2 writer';
    END IF;
END $$;
ALTER TABLE shadow_v2.control ADD COLUMN IF NOT EXISTS direct_verified_at timestamptz;
