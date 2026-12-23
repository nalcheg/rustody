use chrono::NaiveDateTime;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Tenant {
    pub id: Uuid,
    pub name: String,
    pub parent_tenant_id: Option<Uuid>,
    pub api_key_hash: String,
    pub webhook_url: Option<String>,
    pub created_at: NaiveDateTime,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Network {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Chain {
    pub id: String,
    pub network_id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Asset {
    pub id: String,
    pub chain_id: String,
    pub contract_address: Option<String>,
    pub symbol: String,
    pub decimals: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Address {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub network_id: String,
    pub address_hash: String,
    pub derivation_path: String,
    pub created_at: NaiveDateTime,
}

use sqlx::types::BigDecimal;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct IngressTransaction {
    pub id: Uuid,
    pub chain_id: String,
    pub address_id: Uuid,
    pub tx_hash: String,
    pub output_index: i32,
    pub amount: BigDecimal,
    pub asset_id: String,
    pub block_number: Option<i64>,
    pub status: String,
    pub created_at: NaiveDateTime,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct EgressTransaction {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub chain_id: String,
    pub address_id: Option<Uuid>,
    pub tx_hash: Option<String>,
    pub to_address: Option<String>,
    pub change_vout: Option<i32>,
    pub fee: Option<BigDecimal>,
    pub amount: BigDecimal,
    pub asset_id: String,
    pub block_number: Option<i64>,
    pub status: String,
    pub created_at: NaiveDateTime,
    pub updated_at: NaiveDateTime,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Balance {
    pub id: Uuid,
    pub address_id: Uuid,
    pub chain_id: String,
    pub asset_id: String,
    pub balance: Decimal,
    pub updated_at: NaiveDateTime,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Utxo {
    pub id: Uuid,
    pub chain_id: String,
    pub address_id: Uuid,
    pub tx_hash: String,
    pub vout: i32,
    pub amount: BigDecimal,
    pub script_pubkey: String,
    pub block_number: Option<i64>,
    pub status: String,
    pub is_change: bool,
    pub locked_by_tx_id: Option<Uuid>,
    pub spent_tx_hash: Option<String>,
    pub created_at: NaiveDateTime,
    pub updated_at: NaiveDateTime,
}
