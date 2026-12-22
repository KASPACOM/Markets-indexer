-- Cost the indexed match set before EXISTS applies its early-match estimate.
-- An unrelated family must not scan the entire retained backlog on every read.
WITH matching AS MATERIALIZED (
    SELECT 1 FROM indexer_deferred_decodes
    WHERE status='pending' AND covenant_ids @> ARRAY[$1]::bytea[]
)
SELECT EXISTS(SELECT 1 FROM matching)
