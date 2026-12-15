-- Isolate the match set so generic plans cost the indexed dependency lookup
-- without EXISTS' optimistic early-match estimate. Do not weaken any predicate.
WITH matching AS MATERIALIZED (
    SELECT 1 FROM indexer_deferred_decodes d
    WHERE status='pending' AND ($4::bigint IS NULL OR sequence<$4)
      AND (txid=ANY($1) OR txid=ANY($2) OR covenant_ids && $3
           OR covenant_ids && ARRAY(
               SELECT u.covenant_id FROM covenant_utxos u
               JOIN unnest($2::bytea[],$5::int[]) AS p(txid,vout)
                 ON u.txid=p.txid AND u.vout=p.vout))
)
SELECT CASE WHEN (SELECT pending_count FROM indexer_deferred_decode_capacity WHERE singleton)=0
    THEN FALSE ELSE EXISTS(SELECT 1 FROM matching) END
