CREATE INDEX IF NOT EXISTS covenant_utxos_inconsistent_active_spend_idx ON public.covenant_utxos(created_block) WHERE status='active' AND (spent_block IS NOT NULL OR spent_by_txid IS NOT NULL);
CREATE INDEX IF NOT EXISTS blocks_noncanonical_hash_idx ON public.blocks(hash) WHERE NOT is_chain_block;
CREATE INDEX IF NOT EXISTS covenant_utxos_active_created_block_idx ON public.covenant_utxos(created_block) WHERE status='active';
