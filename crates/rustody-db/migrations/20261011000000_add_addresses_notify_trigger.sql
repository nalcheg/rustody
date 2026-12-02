CREATE OR REPLACE FUNCTION notify_address_change()
RETURNS trigger AS $$
DECLARE
    payload JSON;
BEGIN
    payload := json_build_object(
        'id', NEW.id,
        'tenant_id', NEW.tenant_id,
        'network_id', NEW.network_id,
        'address_hash', NEW.address_hash,
        'derivation_path', NEW.derivation_path
    );

    PERFORM pg_notify('addresses_channel', payload::text);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER address_change_trigger
AFTER INSERT ON addresses
FOR EACH ROW
EXECUTE FUNCTION notify_address_change();
