DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns 
        WHERE table_name = 'assets' AND column_name = 'address'
    ) THEN
        ALTER TABLE assets RENAME COLUMN address TO contract_address;
    END IF;
END $$;

ALTER TABLE assets ALTER COLUMN contract_address DROP NOT NULL;

UPDATE assets SET contract_address = NULL WHERE contract_address = 'native';

ALTER TABLE assets DROP COLUMN IF EXISTS asset_type;

ALTER TABLE assets DROP CONSTRAINT IF EXISTS assets_chain_id_address_key;
ALTER TABLE assets DROP CONSTRAINT IF EXISTS assets_chain_id_contract_address_key;
ALTER TABLE assets ADD CONSTRAINT assets_chain_id_contract_address_key UNIQUE NULLS NOT DISTINCT (chain_id, contract_address);
