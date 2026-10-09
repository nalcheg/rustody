ALTER TABLE assets RENAME COLUMN address TO contract_address;
ALTER TABLE assets ALTER COLUMN contract_address DROP NOT NULL;

CREATE OR REPLACE FUNCTION notify_asset_config_change()
RETURNS trigger AS $$
DECLARE
    payload JSON;
    is_active BOOLEAN;
BEGIN
    IF NEW.deleted_at IS NULL THEN
        is_active := true;
    ELSE
        is_active := false;
    END IF;

    payload := json_build_object(
        'id', NEW.id,
        'chain_id', NEW.chain_id,
        'contract_address', NEW.contract_address,
        'symbol', NEW.symbol,
        'decimals', NEW.decimals,
        'is_active', is_active
    );

    PERFORM pg_notify('config_assets_channel', payload::text);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
