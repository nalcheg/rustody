DROP TABLE IF EXISTS transactions;
DROP TYPE IF EXISTS transaction_direction;

CREATE TABLE ingress_transactions (
    id UUID PRIMARY KEY,
    chain_id VARCHAR(32) NOT NULL REFERENCES chains(id),
    address_id UUID NOT NULL REFERENCES addresses(id),
    tx_hash VARCHAR(255) NOT NULL,
    amount NUMERIC(78, 0) NOT NULL,
    asset_id VARCHAR(64) NOT NULL,
    block_number BIGINT,
    status transaction_status NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    FOREIGN KEY (asset_id, chain_id) REFERENCES assets(id, chain_id),
    UNIQUE (chain_id, tx_hash, address_id, asset_id)
);

CREATE INDEX idx_ingress_transactions_address_id ON ingress_transactions(address_id);
CREATE INDEX idx_ingress_transactions_tx_hash ON ingress_transactions(tx_hash);
CREATE INDEX idx_ingress_transactions_chain_asset ON ingress_transactions(chain_id, asset_id);

CREATE TABLE egress_transactions (
    id UUID PRIMARY KEY,
    chain_id VARCHAR(32) NOT NULL REFERENCES chains(id),
    address_id UUID NOT NULL REFERENCES addresses(id),
    tx_hash VARCHAR(255) NOT NULL,
    amount NUMERIC(78, 0) NOT NULL,
    asset_id VARCHAR(64) NOT NULL,
    block_number BIGINT,
    status transaction_status NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    FOREIGN KEY (asset_id, chain_id) REFERENCES assets(id, chain_id),
    UNIQUE (chain_id, tx_hash, address_id, asset_id)
);

CREATE INDEX idx_egress_transactions_address_id ON egress_transactions(address_id);
CREATE INDEX idx_egress_transactions_tx_hash ON egress_transactions(tx_hash);
CREATE INDEX idx_egress_transactions_chain_asset ON egress_transactions(chain_id, asset_id);
