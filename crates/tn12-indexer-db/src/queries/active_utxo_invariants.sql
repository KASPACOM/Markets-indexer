SELECT EXISTS (
 SELECT 1 FROM public.covenant_utxos u JOIN public.blocks b ON b.hash=u.created_block
 WHERE u.status='active' AND (u.spent_block IS NOT NULL OR u.spent_by_txid IS NOT NULL)
) OR EXISTS (
 SELECT 1 FROM public.blocks b JOIN public.covenant_utxos u ON u.created_block=b.hash
 WHERE NOT b.is_chain_block AND u.status='active'
)
