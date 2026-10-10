ALTER TABLE addresses RENAME COLUMN derivation_path_reference TO derivation_path;

ALTER TYPE transaction_status ADD VALUE 'QUEUED';

ALTER TABLE egress_transactions ALTER COLUMN tx_hash DROP NOT NULL;

ALTER TABLE egress_transactions DROP CONSTRAINT IF EXISTS egress_transactions_chain_id_tx_hash_address_id_asset_id_key;

CREATE UNIQUE INDEX egress_transactions_chain_tx_addr_asset_idx
    ON egress_transactions (chain_id, tx_hash, address_id, asset_id) 
    WHERE tx_hash IS NOT NULL;
