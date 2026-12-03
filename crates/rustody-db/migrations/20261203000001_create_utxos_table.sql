CREATE TYPE utxo_status AS ENUM ('PENDING', 'AVAILABLE', 'LOCKED', 'SPENT', 'DROPPED');

CREATE TABLE utxos (
    id UUID PRIMARY KEY,
    chain_id VARCHAR(32) NOT NULL REFERENCES chains(id),
    address_id UUID NOT NULL REFERENCES addresses(id),
    tx_hash VARCHAR(255) NOT NULL,
    vout INTEGER NOT NULL CHECK (vout >= 0),
    amount NUMERIC(78, 0) NOT NULL,
    script_pubkey TEXT NOT NULL,
    block_number BIGINT,
    status utxo_status NOT NULL DEFAULT 'PENDING',
    locked_by_tx_id UUID REFERENCES egress_transactions(id),
    spent_tx_hash VARCHAR(255),
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE (chain_id, tx_hash, vout)
);

CREATE INDEX idx_utxos_address_chain_status ON utxos (address_id, chain_id, status);
CREATE INDEX idx_utxos_chain_status ON utxos (chain_id, status);
CREATE INDEX idx_utxos_locked_by_tx_id ON utxos (locked_by_tx_id) WHERE locked_by_tx_id IS NOT NULL;
