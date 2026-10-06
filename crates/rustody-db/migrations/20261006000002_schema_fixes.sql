CREATE TYPE transaction_direction AS ENUM ('INGRESS', 'EGRESS');
CREATE TYPE transaction_status AS ENUM ('PENDING', 'CONFIRMED', 'FAILED', 'DROPPED', 'REPLACED');

ALTER TABLE transactions
    ALTER COLUMN direction TYPE transaction_direction 
    USING CASE 
        WHEN direction = 'INCOMING' THEN 'INGRESS'::transaction_direction
        WHEN direction = 'OUTGOING' THEN 'EGRESS'::transaction_direction
        ELSE 'INGRESS'::transaction_direction
    END,
    ALTER COLUMN status TYPE transaction_status 
    USING status::transaction_status;

ALTER TABLE transactions ADD CONSTRAINT unique_tx_direction UNIQUE (chain_id, tx_hash, direction);

CREATE OR REPLACE FUNCTION enforce_tenant_depth()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.parent_tenant_id IS NOT NULL THEN
        IF EXISTS (
            SELECT 1 FROM tenants 
            WHERE id = NEW.parent_tenant_id 
              AND parent_tenant_id IS NOT NULL
        ) THEN
            RAISE EXCEPTION 'Tenant hierarchy depth cannot exceed 1';
        END IF;
    END IF;

    IF TG_OP = 'UPDATE' AND NEW.parent_tenant_id IS NOT NULL AND OLD.parent_tenant_id IS DISTINCT FROM NEW.parent_tenant_id THEN
        IF EXISTS (
            SELECT 1 FROM tenants 
            WHERE parent_tenant_id = NEW.id
        ) THEN
            RAISE EXCEPTION 'Tenant hierarchy depth cannot exceed 1';
        END IF;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER enforce_tenant_depth_trigger
BEFORE INSERT OR UPDATE ON tenants
FOR EACH ROW
EXECUTE FUNCTION enforce_tenant_depth();
