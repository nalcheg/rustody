CREATE TABLE tenants (
    id UUID PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    parent_tenant_id UUID REFERENCES tenants(id),
    api_key_hash VARCHAR(255) NOT NULL,
    webhook_url TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_tenants_parent_id ON tenants(parent_tenant_id);

CREATE TABLE networks (
    id VARCHAR(32) PRIMARY KEY,
    name VARCHAR(255) NOT NULL
);

CREATE TABLE chains (
    id VARCHAR(32) PRIMARY KEY,
    network_id VARCHAR(32) NOT NULL REFERENCES networks(id),
    name VARCHAR(255) NOT NULL
);

CREATE TABLE assets (
    id VARCHAR(64) PRIMARY KEY,
    chain_id VARCHAR(32) NOT NULL REFERENCES chains(id),
    asset_type VARCHAR(50) NOT NULL,
    address VARCHAR(255) NOT NULL,
    symbol VARCHAR(50) NOT NULL,
    decimals INTEGER NOT NULL,
    UNIQUE(chain_id, address)
);

CREATE TABLE addresses (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    network_id VARCHAR(32) NOT NULL REFERENCES networks(id),
    address_hash VARCHAR(255) NOT NULL,
    derivation_path_reference VARCHAR(255) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE(tenant_id, address_hash, network_id)
);
CREATE INDEX idx_addresses_tenant_id ON addresses(tenant_id);
CREATE INDEX idx_addresses_hash ON addresses(address_hash);

CREATE TABLE transactions (
    id UUID PRIMARY KEY,
    chain_id VARCHAR(32) NOT NULL REFERENCES chains(id),
    address_id UUID NOT NULL REFERENCES addresses(id),
    tx_hash VARCHAR(255) NOT NULL,
    direction VARCHAR(50) NOT NULL,
    amount NUMERIC(78, 0) NOT NULL,
    asset_id VARCHAR(64) NOT NULL REFERENCES assets(id),
    block_number BIGINT,
    status VARCHAR(50) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_transactions_address_id ON transactions(address_id);
CREATE INDEX idx_transactions_tx_hash ON transactions(tx_hash);
CREATE INDEX idx_transactions_chain_asset ON transactions(chain_id, asset_id);

CREATE TABLE balances (
    id UUID PRIMARY KEY,
    address_id UUID NOT NULL REFERENCES addresses(id),
    chain_id VARCHAR(32) NOT NULL REFERENCES chains(id),
    asset_id VARCHAR(64) NOT NULL REFERENCES assets(id),
    balance NUMERIC(78, 0) NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE(address_id, chain_id, asset_id)
);
CREATE INDEX idx_balances_address_id ON balances(address_id);
