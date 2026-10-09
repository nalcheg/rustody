ALTER TABLE transactions DROP CONSTRAINT IF EXISTS transactions_asset_id_fkey;
ALTER TABLE balances DROP CONSTRAINT IF EXISTS balances_asset_id_fkey;
ALTER TABLE transactions DROP CONSTRAINT IF EXISTS transactions_asset_id_chain_id_fkey;
ALTER TABLE balances DROP CONSTRAINT IF EXISTS balances_asset_id_chain_id_fkey;

UPDATE assets SET id = split_part(id, ':', 2) WHERE id LIKE '%:%';
UPDATE transactions SET asset_id = split_part(asset_id, ':', 2) WHERE asset_id LIKE '%:%';
UPDATE balances SET asset_id = split_part(asset_id, ':', 2) WHERE asset_id LIKE '%:%';

ALTER TABLE assets DROP CONSTRAINT IF EXISTS assets_pkey CASCADE;

ALTER TABLE assets ADD PRIMARY KEY (id, chain_id);

ALTER TABLE transactions
    ADD CONSTRAINT transactions_asset_id_chain_id_fkey
    FOREIGN KEY (asset_id, chain_id) REFERENCES assets(id, chain_id);

ALTER TABLE balances
    ADD CONSTRAINT balances_asset_id_chain_id_fkey
    FOREIGN KEY (asset_id, chain_id) REFERENCES assets(id, chain_id);
