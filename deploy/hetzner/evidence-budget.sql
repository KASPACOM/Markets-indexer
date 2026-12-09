-- Hetzner DEV only. The first 20 minutes retained about 157 MB, so the
-- default 20 GiB budget would stop intake before seven-day retirement starts.
-- 128 GiB is an initial measured-workload allowance, not a physical DB quota.
BEGIN;
SET LOCAL lock_timeout='2s';
DO $$
DECLARE c shadow_v2.control%ROWTYPE;
BEGIN
    SELECT * INTO STRICT c FROM shadow_v2.control FOR UPDATE;
    IF c.seed_manifest->>'data_scope' IS DISTINCT FROM 'fresh-dev-observed' THEN
        RAISE EXCEPTION 'capacity configuration is restricted to fresh DEV';
    END IF;
    IF c.retained_bytes > 137438953472 THEN
        RAISE EXCEPTION 'current evidence already exceeds proposed capacity';
    END IF;
    UPDATE shadow_v2.control SET max_retained_bytes=137438953472;
END $$;
COMMIT;
