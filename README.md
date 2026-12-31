# Rustody

Rustody is a high-performance, modular cryptocurrency custody and deposit monitoring engine built in Rust. It is engineered with a multi-tenant, zero-trust security architecture, delegating all cryptographic seed management, hardened key derivation, and transaction signing to HashiCorp Vault while coordinating high-throughput blockchain ingestion and accounting via PostgreSQL and NATS JetStream.

---

## Table of Contents

- [Core Principles & Security Model](#core-principles--security-model)
- [System Architecture](#system-architecture)
  - [Topology Overview](#topology-overview)
  - [Workspace Structure](#workspace-structure)
  - [Component Status Matrix](#component-status-matrix)
- [Infrastructure Dependencies](#infrastructure-dependencies)
  - [PostgreSQL](#postgresql)
  - [HashiCorp Vault](#hashicorp-vault)
  - [NATS JetStream](#nats-jetstream)
  - [Blockchain RPC / WebSocket](#blockchain-rpc--websocket)
- [Configuration](#configuration)
- [Getting Started](#getting-started)
  - [Prerequisites](#prerequisites)
  - [Database Setup & Migrations](#database-setup--migrations)
  - [Running the Services](#running-the-services)
- [End-to-End Workflow & API Usage](#end-to-end-workflow--api-usage)
  - [1. Create Tenant (Manager API)](#1-create-tenant-manager-api)
  - [2. Initialize Network Key in Vault (Manager API)](#2-initialize-network-key-in-vault-manager-api)
  - [3. Generate Deposit Address (Tenant API)](#3-generate-deposit-address-tenant-api)
  - [5. Create Egress Transaction (Tenant API)](#5-create-egress-transaction-tenant-api)
  - [6. Blockchain Ingestion & Address Tracking](#6-blockchain-ingestion--address-tracking)
  - [Interactive API Documentation (Swagger UI)](#interactive-api-documentation-swagger-ui)
- [Database Schema & Fixtures](#database-schema--fixtures)
  - [Full PostgreSQL Schema](#full-postgresql-schema)
  - [Default Network & Asset Fixtures](#default-network--asset-fixtures)
- [Development & Workspace Commands](#development--workspace-commands)

---

## Core Principles & Security Model

1. **Zero-Trust Secrets (Vault Plugin):**
   The Rustody application layer never stores, receives, or loads private keys or mnemonic seeds into memory. Address derivation and transaction signing are delegated to a HashiCorp Vault custom secrets engine.
2. **Strict Hardened Derivation:**
   All derived paths enforce BIP-44 hardened key paths (`m/44'/coin_type'/0'/0'/index'`). EVM networks share `coin_type=60`, enabling a single address per tenant index across Ethereum, BSC, Arbitrum, and other EVM-compatible networks. Non-EVM networks use their designated coin types (e.g., Tron `195`, Bitcoin `0`).
3. **Atomic Base Units:**
   All financial values are stored and calculated in atomic integer base units (such as wei or satoshis) using PostgreSQL `NUMERIC(78, 0)`. Decimal conversions are reserved exclusively for the presentation layer.
4. **API Segregation & Multi-Tenancy:**
   Administrative operations (tenant provisioning, key generation) reside in `manager-api` behind bearer token authentication. Client deposit workflows belong to `tenant-api` secured via hashed `X-API-Key` credentials.

---

## System Architecture

### Topology Overview

```
                                     +-----------------------------------+
                                     |      HashiCorp Vault Engine       |
                                     |   (Custom Secrets Plugin: BIP-44) |
                                     +---+---------------+-----------+---+
                                         ^               ^           ^
                        Derive Address   |    Create Key |           | Sign Tx
                         +---------------+               |           |
                         |                               |           |
+-------------------+    |     +-------------------+     |           |     +-------------------+
|    Tenant API     |----+     |    Manager API    |-----+           |     |  EVM Node / RPC   |
|    (Port 8000)    |          |    (Port 8001)    |                 |     |   (WSS / HTTP)    |
+----+---------+----+          +---------+---------+                 |     +----+---------+----+
     |         |                         |                           |          |         ^
     |         | Publish                 | Insert Tenant             |          | Block   | Broadcast
     |         | evm.tx.request.*        | & Credentials             |          | Stream  | Signed Tx
     |         v                         v                           |          v         |
     |   +-------------------------------------------------+         |     +----+---------+----+
     |   |                   PostgreSQL                    |         |     |evm-block-listener |
     |   | (tenants, addresses, transactions, balances)    |         |     +----+---------+----+
     |   +-------------------------------------------------+         |          |
     |             ^                           ^                     |          | Publish
     | Store Tx    | Polling Tracked Addrs     | Update Tx Status    |          | evm.blocks.*
     | & Addrs     |                           |                     |          v
     |             |                           |                     |     +----+--------------+
     |   +---------+---------+                 +---------------------+-----|    evm-caster     |
     |   |   evm-tx-parser   |                                             +----+--------------+
     |   +---------+---------+                                                  ^
     |             ^                                                            | Pull Request
     |             | Pull Stream Messages                                       | evm.tx.request.*
     |             | (EVM_BLOCKS)                                               | (EVM_TX_REQUEST_*)
     |   +---------+------------------------------------------------------------+----+
     +-->|                               NATS JetStream                              |
         +---------------------------------------------------------------------------+
```

### Workspace Structure

The repository is structured as a Cargo workspace partitioned into domain libraries (`crates/`) and runnable microservices (`services/`):

```
rustody/
├── crates/
│   ├── rustody-core/       # Domain types, Vault client, BIP-44 derivation utilities
│   ├── rustody-db/         # SQLx migrations, schema fixtures, and DB access queries
│   └── rustody-chains/     # Chain interaction interfaces and providers
└── services/
    ├── manager-api/        # Administrative REST API (tenants and key provisioning)
    ├── tenant-api/         # Client REST API (address generation & management)
    ├── evm-block-listener/ # WebSocket listener streaming block hashes into NATS
    ├── evm-tx-parser/      # NATS consumer fetching full blocks & scanning transactions and ERC20 transfers
    ├── evm-caster/         # NATS consumer assembling, signing with Vault, and broadcasting EVM transactions
    ├── hash-scout/         # Lightweight ZeroMQ subscriber streaming UTXO block hashes into NATS
    ├── utxo-sifter/        # NATS consumer fetching UTXO blocks (BTC/Doge), caching addresses, parsing deposits
    └── tx-scanner/         # Transaction confirmation scanner (in progress)
```

### Component Status Matrix

| Component | Type | Status | Primary Responsibility |
| :--- | :--- | :--- | :--- |
| `crates/rustody-core` | Crate | **Active** | Core schemas, BIP-44 derivation paths, Vault HTTP client. |
| `crates/rustody-db` | Crate | **Active** | Postgres migrations, seed fixtures, connection pools, and queries. |
| `crates/rustody-chains` | Crate | **Active** | Blockchain provider abstractions and network adapters. |
| `manager-api` | Service | **Active** | Tenant creation, API key generation, Vault key initialization. |
| `tenant-api` | Service | **Active** | Tenant-authenticated address generation, management, and egress tx creation. |
| `evm-block-listener` | Service | **Active** | Subscribes to EVM block headers via WSS, publishes block hash/number to NATS. |
| `evm-tx-parser` | Service | **Active** | Pulls block notifications from NATS, fetches transactions & logs, filters against tracked addresses. |
| `evm-caster` | Service | **Active** | Consumes egress requests, resolves nonces/fees, signs EIP-1559 txs via Vault, broadcasts via RPC. |
| `hash-scout` | Service | **Active** | Subscribes to UTXO block hashes via ZeroMQ, publishes block hashes to NATS. |
| `utxo-sifter` | Service | **Active** | Consumes UTXO block notifications, queries BTC/Doge RPCs, scans tracked addresses, inserts pending ingress txs. |
| `tx-scanner` | Service | *Scaffold* | Background transaction confirmation and status tracker. |

---

## Infrastructure Dependencies

Rustody delegates infrastructure state and real-time messaging to specialized external systems. Access is configured entirely through environment variables.

### PostgreSQL
- **Role:** System of record for tenants, API keys, tracked addresses, assets, transactions, and balances.
- **Key Features Used:** Native `UUID` primary/foreign keys and arbitrary-precision `NUMERIC(78, 0)` columns for cryptographic atomic units.
- **Configured via:** `DATABASE_URL`

### HashiCorp Vault
- **Role:** Hardware/software root-of-trust running a custom Go secrets engine plugin. Houses the root master seeds and performs BIP-44 child key derivation and transaction signing.
- **Configured via:** `VAULT_ADDR`, `VAULT_TOKEN` (or `ROOT_TOKEN`)

### NATS JetStream
- **Role:** High-throughput, persistent event streaming backbone. Decouples raw blockchain ingestion (`evm-block-listener`, `hash-scout`) from downstream parsing, filtering, and balance mutations (`evm-tx-parser`, `utxo-sifter`), and buffers egress transaction requests from `tenant-api` to `evm-caster`.
- **Streams:**
  - `EVM_BLOCKS` (subject: `evm.blocks.*`): Consumed by durable pull consumer `evm_tx_parser_worker`.
  - `EVM_TX_REQUEST_<CHAIN_ID>` (subject: `evm.tx.request.<chain_id>`): Consumed by durable pull consumer `evm_caster_<CHAIN_ID>`.
  - `UTXO_BLOCKS_<CHAIN_ID>` (subject: `utxo.blocks.<chain_id>`): Published by `hash-scout` and consumed by durable pull consumer `utxo_sifter_worker_<CHAIN_ID>`.
- **Configured via:** `NATS_URL`

### Blockchain Node Connections (RPC / WebSocket / ZMQ)
- **Role:** Full node connections for EVM and UTXO networks.
- **Configured via:**
  - EVM: `EVM_WS_SUBSCRIBER` (or `<CHAIN_ID_UPPER>_WS`) and `EVM_RPC` (or `<CHAIN_ID_UPPER>_RPC`)
  - UTXO: `<CHAIN_ID_UPPER>_ZMQ_URL` (e.g. `BTC_ZMQ_URL`, `DOGE_ZMQ_URL`) and `<CHAIN_ID_UPPER>_RPC_URL` (e.g. `BTC_RPC_URL`, `DOGE_RPC_URL`)

---

## Configuration

Environment variables can be defined in a `.env` file at the root of the workspace. See [.env.example](.env.example) for reference:

```bash
# Environment Mode: "development", "staging", "prod" / "production"
# (Swagger UI is disabled when set to prod/production)
APP_ENV=development

# Database Connection
DATABASE_URL=postgres://postgres:postgres@localhost:5432/rustody

# NATS JetStream Broker
NATS_URL=nats://localhost:4222

# HashiCorp Vault Instance
VAULT_ADDR=http://127.0.0.1:8200
VAULT_TOKEN=root

# Manager API Token (Bearer Auth)
MANAGER_API_KEY=change_me_in_production_manager_token

# EVM WebSocket Subscriber URL (for evm-block-listener)
EVM_WS_SUBSCRIBER=wss://eth-mainnet.g.alchemy.com/v2/your-api-key

# EVM RPC Endpoint URL (for evm-tx-parser)
EVM_RPC=https://eth-mainnet.g.alchemy.com/v2/your-api-key

# Load database seed fixtures on startup in evm-tx-parser (optional)
RUN_FIXTURES=false
```

---

## Getting Started

### Prerequisites

- **Rust toolchain:** 1.80+ (`cargo`, `rustc`)
- **PostgreSQL:** 14+ instance running and accessible
- **NATS Server:** 2.10+ with JetStream enabled (`nats-server -js`)
- **HashiCorp Vault:** Configured with the Rustody custom secrets engine plugin mounted
- **EVM WebSocket RPC:** Access to an Ethereum or EVM-compatible node endpoint

### Database Setup & Migrations

Database migrations are located in `crates/rustody-db/migrations` and run automatically on startup of `evm-tx-parser`. You can also execute them manually via SQL:

```bash
# Apply schema migrations directly
psql "$DATABASE_URL" -f crates/rustody-db/migrations/20261006000001_initial_postgres_schema.sql

# (Optional) Seed standard networks and assets fixtures
psql "$DATABASE_URL" -f crates/rustody-db/fixtures/01_initial_data.sql
```

### Running the Services

Each service can be compiled and executed independently from the repository root:

```bash
# 1. Run the administrative Manager API (Port 8001)
cargo run --bin manager-api

# 2. Run the client-facing Tenant API (Port 8000)
cargo run --bin tenant-api

# 3. Run the EVM Block Listener (ingests from RPC into NATS for a specific chain)
cargo run --bin evm-block-listener <chain_id>

# 4. Run the EVM Transaction Parser (filters NATS stream against DB for a specific chain)
cargo run --bin evm-tx-parser <chain_id>

# 5. Run the EVM Caster (signs and broadcasts egress transactions for a specific chain)
cargo run --bin evm-caster <chain_id>
```

---

## End-to-End Workflow & API Usage

### 1. Create Tenant (Manager API)

Administrative creation of a new customer/tenant generates a unique UUID and an API key with the `rt_` prefix.

```bash
curl -s -X POST http://localhost:8001/tenants \
  -H "Authorization: Bearer change_me_in_production_manager_token" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Acme Payments"
  }'
```

**Response:**
```json
{
  "id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "name": "Acme Payments",
  "api_key": "rt_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
}
```

> **Note:** The API key is hashed using SHA-256 before storage in PostgreSQL. Store the plaintext `api_key` securely; it cannot be retrieved again.

---

### 2. Initialize Network Key in Vault (Manager API)

Before addresses can be derived for a tenant, the manager initializes the tenant's base hardened key on the designated network (e.g. `evm`, `tron`, `btc`):

```bash
curl -s -X POST http://localhost:8001/tenants/a1b2c3d4-e5f6-7890-abcd-ef1234567890/keys \
  -H "Authorization: Bearer change_me_in_production_manager_token" \
  -H "Content-Type: application/json" \
  -d '{
    "network_id": "evm"
  }'
```

**Response:**
```json
{
  "tenant_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "status": "created"
}
```

---

### 3. Generate Deposit Address (Tenant API)

The tenant uses their API key in the `X-API-Key` header to generate deterministic deposit addresses. Derivation indices automatically increment per tenant and network:

```bash
curl -s -X POST http://localhost:8000/addresses \
  -H "X-API-Key: rt_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" \
  -H "Content-Type: application/json" \
  -d '{
    "network_id": "evm"
  }'
```

**Response:**
```json
{
  "id": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "address": "0x71C...397"
}
```

The resulting address is stored in the `addresses` table and immediately tracked across all EVM chains associated with the network.

---

### 5. Create Egress Transaction (Tenant API)

This endpoint creates an egress transaction request, validates it against supported assets and registered tenant addresses, stores the request in PostgreSQL with `QUEUED` status, and queues it via NATS JetStream (`evm.tx.request.<chain_id>`) for `evm-caster` to sign and broadcast.

```bash
curl -s -X POST http://localhost:8000/createtx \
  -H "X-API-Key: rt_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" \
  -H "Content-Type: application/json" \
  -d '{
    "id": "e2f1a3b4-56c7-8901-abcd-ef0123456789",
    "chain_id": "eth",
    "asset_id": "eth",
    "amount": "0.5",
    "from_address": "0x71C6793F1CE44e392E7356260aEB107Fef325397",
    "to_address": "0x1234567890123456789012345678901234567890"
  }'
```

**Response:**
```json
{
  "id": "e2f1a3b4-56c7-8901-abcd-ef0123456789",
  "status": "QUEUED"
}
```

---

### 6. Blockchain Ingestion & Address Tracking

1. **`evm-block-listener`** detects new block headers via WebSocket without transactions and publishes lightweight `EvmBlockPayload` (block number and hash) messages to NATS under `evm.blocks.ethereum`.
2. **`evm-tx-parser`** pulls block notifications from the stream, fetches the full block transactions and ERC-20 transfer logs from the EVM node, and checks them against an in-memory TTL cache of tracked addresses.

---

### Interactive API Documentation (Swagger UI)

In development and staging environments (`APP_ENV != prod`), interactive OpenAPI documentation and Swagger UI are accessible:

- **Manager API Swagger:** `http://localhost:8001/swagger-ui` (OpenAPI spec: `/api-docs/openapi.json`)
- **Tenant API Swagger:** `http://localhost:8000/swagger-ui` (OpenAPI spec: `/api-docs/openapi.json`)

Swagger endpoints are disabled when `APP_ENV=prod` or `APP_ENV=production`.

---

## Database Schema & Fixtures

Per the architecture rules, schema migrations reside strictly in `crates/rustody-db/migrations/` and seed data fixtures in `crates/rustody-db/fixtures/`. 

### Full PostgreSQL Schema

Location: `crates/rustody-db/migrations/`

```sql
CREATE TYPE transaction_status AS ENUM ('PENDING', 'CONFIRMED', 'FAILED', 'DROPPED', 'REPLACED', 'QUEUED');

CREATE TABLE tenants (
    id UUID PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    parent_tenant_id UUID REFERENCES tenants(id),
    api_key_hash VARCHAR(255) NOT NULL,
    webhook_url TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_tenants_parent_id ON tenants(parent_tenant_id);

-- Enforce tenant nesting depth max = 1
CREATE OR REPLACE FUNCTION enforce_tenant_depth()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.parent_tenant_id IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM tenants WHERE id = NEW.parent_tenant_id AND parent_tenant_id IS NOT NULL) THEN
            RAISE EXCEPTION 'Tenant hierarchy depth cannot exceed 1';
        END IF;
    END IF;
    IF TG_OP = 'UPDATE' AND NEW.parent_tenant_id IS NOT NULL AND OLD.parent_tenant_id IS DISTINCT FROM NEW.parent_tenant_id THEN
        IF EXISTS (SELECT 1 FROM tenants WHERE parent_tenant_id = NEW.id) THEN
            RAISE EXCEPTION 'Tenant hierarchy depth cannot exceed 1';
        END IF;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER enforce_tenant_depth_trigger
BEFORE INSERT OR UPDATE ON tenants
FOR EACH ROW EXECUTE FUNCTION enforce_tenant_depth();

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
    id VARCHAR(64) NOT NULL,
    chain_id VARCHAR(32) NOT NULL REFERENCES chains(id),
    contract_address VARCHAR(255),
    symbol VARCHAR(50) NOT NULL,
    decimals INTEGER NOT NULL,
    PRIMARY KEY (id, chain_id),
    UNIQUE NULLS NOT DISTINCT (chain_id, contract_address)
);

CREATE TABLE addresses (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    network_id VARCHAR(32) NOT NULL REFERENCES networks(id),
    address_hash VARCHAR(255) NOT NULL,
    derivation_path VARCHAR(255) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE(tenant_id, address_hash, network_id)
);
CREATE INDEX idx_addresses_tenant_id ON addresses(tenant_id);
CREATE INDEX idx_addresses_hash ON addresses(address_hash);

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

CREATE TABLE ingress_transactions (
    id UUID PRIMARY KEY,
    chain_id VARCHAR(32) NOT NULL REFERENCES chains(id),
    address_id UUID NOT NULL REFERENCES addresses(id),
    tx_hash VARCHAR(255) NOT NULL,
    output_index INTEGER NOT NULL DEFAULT 0 CHECK (output_index >= 0),
    amount NUMERIC(78, 0) NOT NULL,
    asset_id VARCHAR(64) NOT NULL,
    block_number BIGINT,
    status transaction_status NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    FOREIGN KEY (asset_id, chain_id) REFERENCES assets(id, chain_id),
    UNIQUE (chain_id, tx_hash, address_id, asset_id, output_index)
);
CREATE INDEX idx_ingress_transactions_address_id ON ingress_transactions(address_id);
CREATE INDEX idx_ingress_transactions_tx_hash ON ingress_transactions(tx_hash);
CREATE INDEX idx_ingress_transactions_chain_asset ON ingress_transactions(chain_id, asset_id);

CREATE TABLE egress_transactions (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    chain_id VARCHAR(32) NOT NULL REFERENCES chains(id),
    address_id UUID REFERENCES addresses(id),
    tx_hash VARCHAR(255),
    to_address TEXT,
    change_vout INTEGER CHECK (change_vout IS NULL OR change_vout >= 0),
    fee NUMERIC(78, 0),
    amount NUMERIC(78, 0) NOT NULL,
    asset_id VARCHAR(64) NOT NULL,
    block_number BIGINT,
    status transaction_status NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    FOREIGN KEY (asset_id, chain_id) REFERENCES assets(id, chain_id)
);
CREATE INDEX idx_egress_transactions_tenant_id ON egress_transactions(tenant_id);
CREATE INDEX idx_egress_transactions_address_id ON egress_transactions(address_id);
CREATE INDEX idx_egress_transactions_tx_hash ON egress_transactions(tx_hash);
CREATE INDEX idx_egress_transactions_chain_asset ON egress_transactions(chain_id, asset_id);
CREATE UNIQUE INDEX idx_egress_transactions_unique_tx 
    ON egress_transactions (chain_id, tx_hash, address_id, asset_id) 
    WHERE tx_hash IS NOT NULL;

CREATE TABLE balances (
    id UUID PRIMARY KEY,
    address_id UUID NOT NULL REFERENCES addresses(id),
    chain_id VARCHAR(32) NOT NULL REFERENCES chains(id),
    asset_id VARCHAR(64) NOT NULL,
    balance NUMERIC(78, 0) NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    FOREIGN KEY (asset_id, chain_id) REFERENCES assets(id, chain_id),
    UNIQUE(address_id, chain_id, asset_id)
);
CREATE INDEX idx_balances_address_id ON balances(address_id);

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
    is_change BOOLEAN NOT NULL DEFAULT FALSE,
    locked_by_tx_id UUID REFERENCES egress_transactions(id),
    spent_tx_hash VARCHAR(255),
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE (chain_id, tx_hash, vout)
);
CREATE INDEX idx_utxos_address_chain_status ON utxos (address_id, chain_id, status);
CREATE INDEX idx_utxos_chain_status ON utxos (chain_id, status);
CREATE INDEX idx_utxos_locked_by_tx_id ON utxos (locked_by_tx_id) WHERE locked_by_tx_id IS NOT NULL;
```

### Default Network & Asset Fixtures

Location: `crates/rustody-db/fixtures/01_initial_data.sql`

```sql
INSERT INTO networks (id, name)
VALUES ('evm', 'EVM'),
       ('tron', 'TRON'),
       ('btc', 'Bitcoin'),
       ('btc-testnet', 'Bitcoin Testnet'),
       ('btc-regtest', 'Bitcoin Regtest'),
       ('ltc', 'Litecoin'),
       ('ltc-testnet', 'Litecoin Testnet'),
       ('ltc-regtest', 'Litecoin Regtest'),
       ('doge', 'Dogecoin'),
       ('doge-testnet', 'Dogecoin Testnet'),
       ('doge-regtest', 'Dogecoin Regtest')
ON CONFLICT (id) DO UPDATE
SET name = EXCLUDED.name;

INSERT INTO chains (id, network_id, name)
VALUES ('btc', 'btc', 'Bitcoin'),
       ('btc-testnet3', 'btc-testnet', 'Bitcoin Testnet3'),
       ('btc-testnet4', 'btc-testnet', 'Bitcoin Testnet4'),
       ('btc-regtest', 'btc-regtest', 'Bitcoin Regtest'),
       ('ltc', 'ltc', 'Litecoin'),
       ('ltc-testnet', 'ltc-testnet', 'Litecoin Testnet'),
       ('ltc-regtest', 'ltc-regtest', 'Litecoin Regtest'),
       ('doge', 'doge', 'Dogecoin'),
       ('doge-testnet', 'doge-testnet', 'Dogecoin Testnet'),
       ('doge-regtest', 'doge-regtest', 'Dogecoin Regtest'),
       ('eth', 'evm', 'Ethereum'),
       ('eth-sepolia', 'evm', 'Ethereum Sepolia'),
       ('arb', 'evm', 'Arbitrum One'),
       ('arb-sepolia', 'evm', 'Arbitrum Sepolia'),
       ('op', 'evm', 'Optimism'),
       ('op-sepolia', 'evm', 'Optimism Sepolia'),
       ('base', 'evm', 'Base'),
       ('base-sepolia', 'evm', 'Base Sepolia'),
       ('bsc', 'evm', 'BNB Smart Chain'),
       ('bsc-testnet', 'evm', 'BNB Smart Chain Testnet'),
       ('avax', 'evm', 'Avalanche C-Chain'),
       ('avax-fuji', 'evm', 'Avalanche Fuji'),
       ('mantle', 'evm', 'Mantle'),
       ('mantle-sepolia', 'evm', 'Mantle Sepolia'),
       ('polygon', 'evm', 'Polygon'),
       ('polygon-amoy', 'evm', 'Polygon Amoy'),
       ('tron', 'tron', 'TRON Mainnet'),
       ('tron-nile', 'tron', 'TRON Nile Testnet')
ON CONFLICT (id) DO UPDATE
SET network_id = EXCLUDED.network_id,
    name = EXCLUDED.name;

INSERT INTO assets (id, chain_id, contract_address, symbol, decimals)
VALUES ('eth', 'eth', NULL, 'ETH', 18),
       ('eth', 'eth-sepolia', NULL, 'ETH', 18),
       ('eth', 'arb', NULL, 'ETH', 18),
       ('eth', 'arb-sepolia', NULL, 'ETH', 18),
       ('eth', 'op', NULL, 'ETH', 18),
       ('eth', 'op-sepolia', NULL, 'ETH', 18),
       ('eth', 'base', NULL, 'ETH', 18),
       ('eth', 'base-sepolia', NULL, 'ETH', 18),
       ('bnb', 'bsc', NULL, 'BNB', 18),
       ('bnb', 'bsc-testnet', NULL, 'BNB', 18),
       ('avax', 'avax', NULL, 'AVAX', 18),
       ('avax', 'avax-fuji', NULL, 'AVAX', 18),
       ('mnt', 'mantle', NULL, 'MNT', 18),
       ('mnt', 'mantle-sepolia', NULL, 'MNT', 18),
       ('pol', 'polygon', NULL, 'POL', 18),
       ('pol', 'polygon-amoy', NULL, 'POL', 18),
       ('btc', 'btc', NULL, 'BTC', 8),
       ('btc', 'btc-testnet3', NULL, 'BTC', 8),
       ('btc', 'btc-testnet4', NULL, 'BTC', 8),
       ('btc', 'btc-regtest', NULL, 'BTC', 8),
       ('ltc', 'ltc', NULL, 'LTC', 8),
       ('ltc', 'ltc-testnet', NULL, 'LTC', 8),
       ('ltc', 'ltc-regtest', NULL, 'LTC', 8),
       ('doge', 'doge', NULL, 'DOGE', 8),
       ('doge', 'doge-testnet', NULL, 'DOGE', 8),
       ('doge', 'doge-regtest', NULL, 'DOGE', 8),
       ('trx', 'tron', NULL, 'TRX', 6),
       ('trx', 'tron-nile', NULL, 'TRX', 6),
       ('usdt', 'tron', 'TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t', 'USDT', 6),
       ('usdt', 'tron-nile', 'TXYZopYRdj2D9XRtbG411XZZ3kM5VkAeBf', 'USDT', 6),
       ('mtk000', 'eth-sepolia', '0x65F1C26Ee920606D3A1Fd492A0628A22b99226EB', 'MTK000', 18)
ON CONFLICT (id, chain_id) DO UPDATE
SET contract_address = EXCLUDED.contract_address,
    symbol = EXCLUDED.symbol,
    decimals = EXCLUDED.decimals;
```

---

## Development & Workspace Commands

Check compiler diagnostics across all crates and services:

```bash
cargo check --workspace
```

Verify formatting style:

```bash
cargo fmt --check
```

Build release binaries:

```bash
cargo build --workspace --release
```
