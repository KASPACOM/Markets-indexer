-- Serving banks only. Reserve half the bounded journal for the next projection.
-- Existing rows, undo ordering and the per-row/page limits remain unchanged.
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM shadow_v2.identity WHERE format_version=3) THEN
        RAISE EXCEPTION 'projection budget requires a format-3 serving bank';
    END IF;
END $$;
ALTER TABLE serving_v2.bank ADD COLUMN IF NOT EXISTS projection_limit_bytes bigint
    NOT NULL DEFAULT 536870912 CHECK(projection_limit_bytes BETWEEN 134217728 AND 1073741824);
ALTER TABLE serving_v2.bank DROP CONSTRAINT IF EXISTS bank_projection_bytes_check;
ALTER TABLE serving_v2.bank ADD CONSTRAINT bank_projection_bytes_check
    CHECK(projection_bytes BETWEEN 0 AND projection_limit_bytes);
