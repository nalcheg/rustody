ALTER TABLE ingress_transactions
    ADD COLUMN output_index INTEGER NOT NULL DEFAULT 0 CHECK (output_index >= 0);

ALTER TABLE ingress_transactions
    DROP CONSTRAINT IF EXISTS ingress_transactions_chain_id_tx_hash_address_id_asset_id_key;

ALTER TABLE ingress_transactions
    ADD CONSTRAINT ingress_transactions_chain_tx_addr_asset_output_key
    UNIQUE (chain_id, tx_hash, address_id, asset_id, output_index);

ALTER TABLE egress_transactions
    ADD COLUMN change_vout INTEGER CHECK (change_vout IS NULL OR change_vout >= 0),
    ADD COLUMN fee NUMERIC(78, 0);

ALTER TABLE utxos
    ADD COLUMN is_change BOOLEAN NOT NULL DEFAULT FALSE;
