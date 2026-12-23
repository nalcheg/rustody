ALTER TABLE egress_transactions
    ADD COLUMN IF NOT EXISTS tenant_id UUID REFERENCES tenants(id),
    ADD COLUMN IF NOT EXISTS to_address TEXT,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP NOT NULL DEFAULT NOW();

UPDATE egress_transactions e
SET tenant_id = a.tenant_id
FROM addresses a
WHERE e.address_id = a.id
  AND e.tenant_id IS NULL;

ALTER TABLE egress_transactions
    ALTER COLUMN tenant_id SET NOT NULL,
    ALTER COLUMN address_id DROP NOT NULL;

CREATE INDEX IF NOT EXISTS idx_egress_transactions_tenant_id ON egress_transactions(tenant_id);
