SELECT f.source_action_id,f.fill_index,p.party,p.owner,p.scheme AS owner_scheme,c.address,f.txid_hex,f.block_time_ms,
               f.token_id_hex AS canonical_token_id,encode(f.market_id,'hex') AS market_id,f.token_amount AS amount,
               CASE WHEN (f.side='sell') = (p.party='maker') THEN 'in' ELSE 'out' END AS direction,
               f.entrypoint,jsonb_build_array(jsonb_build_object('hash',split_part(f.order_id,':',1),
                   'index',split_part(f.order_id,':',2))) AS input_outpoints,
               jsonb_build_array(jsonb_build_object('txidHex',f.txid_hex,'vout',
                   (a.decoded_args->'feeTrades'->((f.fill_index-1)::INT)->>'buyerOutputIndex')::INT)) AS output_outpoints
        FROM kcc20_fee_trade_executions f
        JOIN covenant_actions a ON a.id=f.source_action_id
        JOIN covenants c ON c.covenant_id=f.market_id
        CROSS JOIN LATERAL (VALUES ('maker',f.maker,f.maker_scheme),('taker',f.taker,f.taker_scheme)) p(party,owner,scheme)
        WHERE f.market_id=$1 AND f.txid=$2 AND f.block_hash=$3
          AND a.inputs->'previousOutpoint'->>'hash'=$4 AND a.inputs->'previousOutpoint'->>'index'=$5
