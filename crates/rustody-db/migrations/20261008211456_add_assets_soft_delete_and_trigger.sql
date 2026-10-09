ALTER TABLE assets ADD COLUMN deleted_at TIMESTAMP;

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
        'address', NEW.address,
        'symbol', NEW.symbol,
        'decimals', NEW.decimals,
        'is_active', is_active
    );

    PERFORM pg_notify('config_assets_channel', payload::text);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER asset_config_change_trigger
AFTER INSERT OR UPDATE ON assets
FOR EACH ROW
EXECUTE FUNCTION notify_asset_config_change();
