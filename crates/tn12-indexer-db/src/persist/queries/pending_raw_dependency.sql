-- Plan matches using total cost rather than assuming EXISTS finds an early row.
-- Keep the exact dependency predicates; the outer EXISTS can still stop early.
WITH matching AS MATERIALIZED (
    SELECT 1 FROM indexer_deferred_decodes
    WHERE status='pending' AND reason LIKE 'identity_dependency:%'
      AND (txid=$1 OR txid=ANY($2) OR covenant_ids && $3)
)
SELECT EXISTS(SELECT 1 FROM matching)
