-- Coverage admission needs the newest unresolved identity, not a scan of all jobs.
-- Online DEV installation uses the equivalent CREATE INDEX CONCURRENTLY first.
CREATE INDEX IF NOT EXISTS indexer_deferred_identity_score
ON indexer_deferred_decodes (blue_score DESC)
WHERE status='pending' AND reason LIKE 'identity_dependency:%';
